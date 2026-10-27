# Learnings

Questions asked at each phase gate, the answers given, and corrections.

## Phase 1: the checker first, and the naive strategy

GO was given without answers to either question. The reference answers are
recorded so they can be checked against later.

**Q1.** The naive code already wraps its read and its write in one
transaction, yet sold 13,681 orders against 500 units. Without changing a
line of Go, what would make the same code stop overselling, and what new kind
of error would it then have to handle?

*Unanswered.* Reference answer: raise the isolation level. Under
REPEATABLE READ or SERIALIZABLE, Postgres refuses to let the second writer
overwrite a row whose version it did not read; the transaction aborts with
SQLSTATE 40001 (serialization failure) instead of committing a lost update.
The code must then catch 40001 and retry the whole transaction, and every
retry costs latency. Correctness moved from the code into the isolation
level (refs/01 §4.2.6, refs/02 §5.1); Phase 2 measures the price.

**Q2.** In the 50,000/s run the checker resolved 36,322 timeouts as
3 happened and 36,319 not. Had the generator recorded timeouts as "fail",
which invariant would have gone red, and why would that be the checker's
error rather than the system's?

*Unanswered.* Reference answer: `no-false-failure` would flag the 3 whose
purchase committed. The system never told those clients "failed"; the client
gave up waiting. Recording a guess as a fact makes the checker accuse a
correct system. The reverse error is worse: a checker that treated timeouts
as failures and ignored them could never notice a system that charges on
timeout and loses the order.

## Phase 2: five strategies, two controls, open-loop measurement

Answers were given in Turkish; they are paraphrased here. Numbers are from
`results/phase2/` and were measured on the limits recorded there (inventory
pool 32 connections, Postgres 2 CPUs, one hot SKU, open loop).

**Q1.** At 2000/s pessimistic still delivered 2000/s (slowly), while
naive-serializable fell to 241/s and optimistic to 128/s. Why does retry-based
concurrency control collapse on one hot row, while a lock only builds a queue?

*Answer.* A lock turns a conflict into waiting: every transaction that gets
the lock completes, no work is thrown away, so throughput stays at capacity and
only the queue and latency grow. With retries, N requests read the same
version, each round yields one winner and N−1 aborts whose work is discarded;
retries add load, load adds conflicts, conflicts add retries, a self-feeding
loop that pushes throughput below capacity. Optimism suits rare conflicts; a
flash sale is the opposite.

*Correct.* Three corrections from measurement (`results/phase2/contention/`):

- N−1 overstates the losers. Once the pool saturates, aborts per success
  plateau: 19.0–19.4 for naive-serializable with 26 transactions open on
  average (11 waiting on the row lock), 6.2–6.3 for optimistic with 31 open.
  Only the transactions whose read lands inside the winner's read-to-commit
  span lose, not every one that is open.
- A lock holds throughput at capacity only while the queue is shorter than
  the client's patience. Pessimistic at 3000/s delivered 1460/s and left
  8818–9715 requests per run unknown: the database finished work for clients
  that had already timed out. The collapse comes through timeouts instead of
  aborts, but it comes.
- The self-feeding loop is visible directly as two stable states at one
  arrival rate. At 1000/s, naive-serializable ran either healthy (no claim
  waited for a connection, 0.3–0.6 aborts per success, 998/s delivered) or
  collapsed (26 open, 19 aborts per success, 402/s) and stayed in that state
  for the whole run; optimistic did the same (0.5–0.8 against 6.1). Which
  state a run lands in was not controlled: the collapsed naive-serializable
  runs were the ones with the contention sampler adding 50 queries/s.

Why optimistic first came out below serializable: an implementation defect,
not the method. Its read ran on a pooled connection of its own and the write
waited for a second one, so the pool wait became the window in which the read
went stale: 8.5–12.6 ms at 1500/s, against under a microsecond when the read
shares the write's connection. One commit fits in each window, so commits were
capped near 1/window: 90–104/s measured, 79–118/s predicted from the three
runs' windows. With the
read moved onto the write's connection, optimistic at 1500/s went from 94/s to
1164/s and from 139–160 to 6.2 aborts per success, above naive-serializable's
416/s. Why serializable still aborts three times as often per success at the
same concurrency is not measured; splitting SQLSTATE 40001 into concurrent
update and read/write dependency would answer it.

**Q2.** Under the same one-second stall, closed-loop p99 was 24.7 ms and
open-loop p99 1134 ms. Which requests did the closed-loop generator never
send, and which number does a real user experience?

*Answer.* Each closed-loop user waits for a reply before sending again, so
during the stall each was stuck on one request; requests whose send time fell
inside the stall were never sent and never measured, leaving one slow sample
per user and a p99 of 24.7 ms. The open-loop generator sends on schedule, so
every request that met the stall waited out the rest of it. Real users do not
wait for each other: they experience the open-loop number, 1134 ms.

*Correct.* One addition: both generators recorded the same maximum (1.10 s
against 1.25 s). Coordinated omission does not hide the stall from the
maximum; it hides how many requests met it, which is what a percentile
measures.

### Addendum, after Phase 3: two open questions measured

*Why does serializable abort three times as often per success as optimistic
at the same concurrency?* The guess was aborts from SERIALIZABLE's own
dependency check, beyond the write conflicts any isolation level has.
Measured by splitting SQLSTATE 40001 on the message Postgres gives
(`results/phase2/serialization-causes/`): at 250, 500 and 1000/s, every one
of the serialization failures was "could not serialize access due to
concurrent update", the second writer of the row aborting, and none was
"due to read/write dependencies". The guess is refuted; the gap is still
unexplained. A remaining candidate, not measured: SERIALIZABLE's
per-transaction bookkeeping making each attempt, and so each lock hold,
longer.

*What were the two stable states at 1000/s?* The self-feeding loop from
the Q1 answer, seen from outside: once a burst pushes the pool to its 32
connections, retries and pool waits lengthen the stale window, which makes
more conflicts, which keeps the pool full, and the run stays collapsed
after the burst has passed. The same strategy measured in the
serialization-causes sweep collapsed at 1000/s without the contention
sampler, delivering 412/s: by then inventory also ran the saga's relay and
expiry loop against the same database, a small, constant extra load. The
Phase 2 knees were measured without it and are re-measured in Phase 5.

## Phase 3: saga, outbox, idempotent consumers, TTL

GO was given without answers to either question. Reference answers are
recorded.

**Q1.** A service commits an order and dies before publishing the event.
Why can a retry of the publish not fix this, when an outbox can?

*Unanswered.* Reference answer: the retry lives in the process that died.
After the crash nothing remembers that a publish is owed: the order row is
in the database, the intention to publish was only in memory. The outbox
writes the intention into the same transaction as the order, so the two
commit or vanish together, and any process that starts later, the
restarted service or another relay, finds the unpublished row and sends it.
In the Phase 3 run, orders `crash000817` and `crash001190` were committed
in the same millisecond their process died and were published 0.3 s and
0.5 s later by its successor (`results/phase3/crash_after_commit.json`).
The price is at-least-once delivery: a relay that dies after publishing and
before marking the row publishes it again.

**Q2.** The order consumer absorbed 2531 duplicates because its
`processed_messages` row is written in the same transaction as the state
change. What goes wrong if the row is written after the effect, in a
separate transaction, and the process dies in between? And in the other
order?

*Unanswered.* Reference answer: effect first, record second: a crash
between them leaves the effect applied with no record, so the redelivery
applies it again, a second release of the same unit or a second charge.
Record first, effect second: a crash between them leaves a record with no
effect, so the redelivery is recognised as a duplicate and skipped, and the
effect never happens, a reservation that is never confirmed and a buyer who
paid. Only one transaction holding both makes the two states "both" or
"neither". It works here because the effect is in the same database as the
record; the Redis strategy's effect is not, which is why its Lua scripts are
made idempotent per key instead.

## Phase 4: the chaos matrix

GO was given without answers to either question. Reference answers are
recorded.

**Q1.** Under the network fault, with the same 2±2 ms added to every store
link, redis and buckets sold all 500 units with no unknown outcome, while
pessimistic sold 212 and left 1571 buyers without an answer. Why does the
same latency hurt the row-lock strategy so much more?

*Unanswered.* Reference answer: latency per round trip is paid while the
lock is held. Pessimistic takes the stock row's lock and keeps it across
every statement of its transaction, about eight round trips, until the
commit; every other claim waits behind it. Its ceiling is roughly one sale
per (round trips × round-trip time), so a few milliseconds per trip cut it
by an order of magnitude, and requests queue past the gateway's deadline.
Redis decrements in one script that runs to completion inside Redis, so no
lock spans a network round trip; buckets spreads the waiting over eight
rows and holds each lock for one statement. With 20±20 ms on the Postgres
link pessimistic delivered nothing at 100/s, sessions sampled holding the
lock "idle in transaction", waiting on the client
(`bench/chaos.go`, degradeNetwork).

**Q2.** For the Redis dual write, why roll an orphaned claim forward into
an order instead of giving the unit back to Redis, and what would giving it
back need to be safe?

*Unanswered.* Reference answer: giving the unit back races the request that
claimed it. If that request's Postgres insert is only slow, not dead, the
unit is returned and later the insert commits: the unit is sold twice.
Rolling forward has no such race; a late insert hits the primary key, and
the buyer, told "unknown", turns out to have bought, which "unknown"
allows. Giving it back safely needs a fence: proof the insert can never
commit, for instance the claim marked abandoned in Redis and the insert
made conditional on the claim still being live, or a deadline after which
the request's transaction is guaranteed to have been aborted. With the
fence in place, roll-back becomes possible; without it, only roll-forward
is safe (`services/inventory/reconcile.go`).
