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

*Source, added after Phase 6:* 128/s is the optimistic sweep at 33c158c,
which read the version on a pooled connection of its own, now
`results/phase2/sweep/optimistic-read-outside-tx.json` (128.8/s).
b311084 moved the read into the writing transaction; the sweep in
`optimistic.json` since then gives 848/s at 2000/s.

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

## Phase 5: benchmarks

GO was given without answers to either question. Reference answers are
recorded.

**Q1.** In the sustained sweep optimistic held half the rate pessimistic
did (500/s against 1000/s), yet in the 50000-buyer burst optimistic left
no buyer unanswered while pessimistic timed out 26110–27305. What explains
the reversal?

*Unanswered.* Reference answer: the two experiments ask different
questions. The sweep never sells out, so every request writes the hot row,
and optimistic pays for conflicts with aborts and retries. In the burst,
500 requests buy and 49500 learn that stock is gone, and the strategies
answer those two ways. Optimistic reads `available` with a plain SELECT and
returns "sold out" without writing (`inventory/optimistic.go`), so once
stock is gone its answers run in parallel. Pessimistic takes `SELECT … FOR
UPDATE` before it can see zero, so every sold-out answer still waits its
turn for the row lock; with the queue past the client's patience the
buyers time out, and postgres sat at 1.16–1.24 cores, waiting rather than
working. The fast path is the one most requests take, and in a flash sale
that is "sold out".

**Q2.** For buckets at N=64, 32% of "sold out" answers came while another
bucket held stock, yet at 2× demand nothing stayed unsold; at 1.1×, 9–17
units did. Why does unsold stock appear only when demand barely exceeds
supply, and what would falling back to another bucket cost?

*Unanswered.* Reference answer: buyers are routed by key hash, so the
number reaching a bucket varies around its mean. At N=64 a bucket holds
about 8 units; at 1.1× about 9 buyers arrive at it on average, and many
buckets get fewer than 8, so their units never sell. At 2× the mean is
about 16 and almost no bucket falls short. Falling back on an empty bucket
would recover the units but changes the sold-out path: near the end each
buyer probes bucket after bucket, so a "sold out" costs up to N statements
instead of one, and buyers converge on the last non-empty buckets,
recreating the hot row the buckets were meant to remove. Keeping a count
of non-empty buckets instead is one more hot key. Not measured.

Every latency below is open-loop, measured from the intended send time,
on one Apple M3 (Docker VM 8 CPUs, 3.83 GiB): postgres 2 CPUs 768 MiB,
inventory 2 CPUs 128 MiB, redis 1 CPU 128 MiB, generator on the host. A
repetition is thrown away and repeated when the generator paused for more
than 1 s or other host processes used more than 0.5 cores; a thrown-away
repetition's checker verdict still counts (`bench/guard.go`).

**Single-service curves** (`results/phase5/sweep`; 8 s windows, first 2 s
excluded, 3 repetitions, stock never runs out; knee = lowest rate with
median goodput under 95% of offered or median p99 over 100 ms):

| strategy | sustained | knee | p99 at sustained |
|---|---|---|---|
| naive-serializable | 500/s | 1000/s (goodput 406/s) | 43.8 ms |
| optimistic | 500/s | 1000/s (goodput 780/s) | 45.7 ms |
| pessimistic | 1000/s | 2000/s (p99 3129.5 ms) | 63.1 ms |
| buckets, N=8 | 3000/s | 4000/s (p99 948.4 ms) | 53.7 ms |
| redis | 3000/s | 4000/s (p99 170.8 ms) | 73.2 ms |
| redis-reconciled | 3000/s | 4000/s (p99 168.3 ms) | 36.1 ms |

Transport alone (no store) held 16000/s with p99 39.4 ms, so every knee
above belongs to the strategy, not to the generator or HTTP. naive failed
the checker at every rate, 250/s included.

**The dual write opened by itself.** In a thrown-away attempt of plain
redis at 6000/s the run collapsed: 30873 of 48000 requests hit the 5 s
client timeout, and the checker found 1179 units neither available nor
sold (`results/runs/sweep/redis/6000/1/report.json`). Redis had handed the
unit out; the request was cancelled before its Postgres insert committed.
Phase 4 needed a frozen Postgres to show this; overload is enough. The
three kept repetitions at the same rate did not collapse and passed, which
is why thrown-away verdicts are kept: the curve point is marked failed.
redis-reconciled is the same strategy with the reconciler on (every
200 ms), the way it would ship. None of its runs produced an unknown
outcome, so these runs show its cost, not its repair; the repair is shown
by `TestRedisReconciliationRollsOrphanedClaimsForward`.

**The checker caught the harness.** The first redis-reconciled sweep failed
at 500/s and 6000/s with orders for keys no client of that repetition ever
sent, 4000 and 48000 "units created". A reconciler pass had read the
previous repetition's claims from Redis, the harness reset both stores,
and the pass then wrote those claims into the new run. A pass and a reset
now hold the same advisory lock (`inventory.ReconcileLock`), which also
keeps two replicas from reconciling at once. The failing runs are kept in
`results/phase5/reset-race`; after the fix every point passed.

**Flash sale: 500 units, 50000 buyers within 1 s, 5 s client timeout**
(`results/phase5/flashsale`, direct inventory path, 3 repetitions). Every
strategy sold exactly 500 and passed every invariant; they differ in what
the other 49500 buyers heard:

| strategy | unknown (timeouts) | p99 | sold out after |
|---|---|---|---|
| redis | 0 | 2043.9–2457.2 ms | 177.4–454.9 ms |
| redis-reconciled | 0 | 3344.2–4061.3 ms | 333.2–649.2 ms |
| optimistic | 0 | 4635.1–4879.3 ms | 1167.5–1476.0 ms |
| naive-serializable | 7950–17755 | 5054.1–5312.6 ms | 2259.7–2585.2 ms |
| buckets, N=8 | 11256–19223 | 5007.3–5028.3 ms | 287.5–859.7 ms |
| pessimistic | 26110–27305 | 5027.3–5044.4 ms | 517.0–894.2 ms |

Once stock is gone, optimistic and redis answer "sold out" from a read with
no lock; pessimistic and buckets still queue for a row lock to learn it,
and postgres sat at 1.16–1.24 cores under pessimistic: waiting, not
working. Under redis the inventory service was the bottleneck at 1.65–1.71
of its 2 cores, postgres at 0.06.

**Stranded inventory, buckets** (`results/phase5/stranded`; 500 units,
buyers at 2000/s, 3 repetitions; a buyer is routed by key hash and told
"sold out" when its bucket is empty, with no fallback). Median stranded
answers, as a share of all sold-out answers, and units left unsold:

| N | demand 1.1× | demand 2× | demand 10× | unsold at 1.1× |
|---|---|---|---|---|
| 1 | 0 (0%) | 0 (0%) | 0 (0%) | 0, 0, 0 |
| 2 | 0 (0%) | 0 (0%) | 0 (0%) | 0, 0, 0 |
| 4 | 1 (2.0%) | 0 (0%) | 0 (0%) | 0, 0, 0 |
| 8 | 12 (24.0%) | 11 (2.2%) | 4 (0.1%) | 0, 0, 0 |
| 16 | 43 (86.0%) | 40 (8.0%) | 36 (0.8%) | 9, 0, 0 |
| 32 | 58 (100%) | 81 (16.2%) | 73 (1.6%) | 8, 5, 11 |
| 64 | 62 (100%) | 160 (32.0%) | 164 (3.6%) | 12, 17, 9 |

Stock is lost only when demand barely exceeds supply: at 2× and 10× every
unit sold at every N. What grows with N is unfairness, buyers turned away
while units remained, and at N ≥ 16 with 1.1× demand, units that never
sell because their bucket's buyers did not come.

**End to end through the saga** (`results/phase5/saga`; gateway, bus, order
service, payment with no injected faults, 10 s windows, 2 s excluded, 2
repetitions, same knee rule): sustained 200/s for naive-serializable and
redis, 150/s for pessimistic, optimistic and buckets; every knee between
200/s and 300/s. At 300/s postgres used 1.28–1.37 cores and the order
service 0.61–0.65 whatever the strategy: the saga's own writes, orders,
outbox and processed messages, bound it, not the inventory claim. With
only 2 repetitions the p99 near the knee is noisy (pessimistic: 122.0 ms at
200/s, 111.2 ms at 300/s).

**Missed:** the 50000-buyer burst was measured on the inventory service's
direct path, not through the saga. Through the saga every buyer, sold out
or not, costs an order row, an outbox row in each of two databases and two
bus messages, so a crowd
far above 200–300/s would hit that knee first; there is no sold-out gate in
front of the saga.

**A coverage check on a random fault is a flaky test.** The crash-after-
commit test asserts that both services crashed, and crashed inventory with
probability 0.002 at points reached only on a successful reservation or
confirmation, about 1000 times a run: two crashes expected, none in about
one run in seven (e^-2). It failed that way twice in a row during this
phase, with every invariant passing. A crash point now also takes `#N`, a
crash on the process's Nth arrival, and the test uses it; the chaos matrix
keeps its probabilities, where nothing asserts that a given point fired.

## Phase 6: the README

The README is generated (`make readme`, `bench/readme/`): every number on
it is read from `results/`, `TestReadmeMatchesResults` fails when the
committed README or plot differs from what the results produce, and
`TestTemplateStatesNoNumbers` fails when the template's prose types a digit
of its own. Writing it from the files rather than from these notes found
four things the notes had wrong or had not said.

- **Naive's chaos cells fail two ways, not one.** Under ambiguous payments
  and the TTL race the checker found no oversell but 150 and 459 units
  missing. Naive writes back an absolute value computed from its read, and
  a release adds one in place, so a claim that read before a concurrent
  release erases it. The Phase 4 write-up called every red cell an oversell.
- **Naive was flagged in 6 of 8 chaos cells, not 4.** Counting only
  `no-oversell` missed the two cells above.
- **The SERIALIZABLE retry rates came from two loads.** 69.3–69.6% of
  attempts aborted at 2000/s, 19.2% at 50000/s (the runs of the final
  `make check`); one range across both would have been a number no load
  produced.
- **"Buckets queue for a row lock once sold out" was not measured.** Its
  claim is a conditional UPDATE on the routed bucket, which on an empty
  bucket need not wait for a lock. The README states only the pessimistic
  case and leaves buckets' and naive-serializable's flash-sale timeouts
  unexplained.

The checker does not read the event log, which the brief asked for; it
reads the stores after the harness has waited for outboxes to drain and
consumer lag to reach zero. The README lists this under the checker's
blind spots.

`make check` runs the unit tests, the README drift test among them, before
the integration tests, and the integration tests rewrite results/phase1–4.
A green `make check` therefore leaves the README stale until `make readme`
runs; the phase commit includes both.

**Q1.** The checker checks safety, not liveness: a system that answers
every request with a timeout, or sells nothing, passes every invariant.
What would catch it, and why can that check not be an invariant over the
final state like the others?

*Answered correctly.* Safety says nothing bad happens and is refuted by
one state (sold ≤ stock); liveness says something good eventually happens
and is a property of behaviour over time. Doing nothing is always safe: a
final state with nothing sold means both "no one asked" and "everyone was
stalled into a timeout", and only the inputs and their timing tell them
apart (how many asked, when, whether stock existed then, what each was
told), which is the history and the event log. Pure liveness cannot be
refuted on a finite trace, so it is made bounded ("within T") to become
testable.

**Q2.** The drift test already compares the README byte for byte with what
the results render. Why does the template also need a test that it types
no number, and what would pass with the drift test alone?

*Answered correctly.* The drift test asks whether the README is the render
of template and results; a number typed into the template is copied by the
render, so the README still matches and the test stays green after the
measurement changes (a retry rate re-measured at 71% still reads 69%). The
literal-number test asks whether every number on the page comes from a
measurement. Both are needed.

## After Phase 6: what the decision log costs

Liveness needs the sold-out decisions, so inventory writes them to
Redpanda (`inventory.decisions`). First written synchronously (the answer
waits for the broker), then asynchronously, after one comparison of a run
at the previous commit (6182 timeouts for optimistic at 50000/s) with one
at the new code (47525). That comparison was not controlled: run-to-run
spread on this machine turned out larger than the effect (the synchronous
code gave 30938 and 24075 back to back, the asynchronous 35893), and the
conclusion "the synchronous log multiplied the timeouts" was withdrawn.
The measurement below replaces it.

Sources: 6182 `results/phase2/correctness.json`; 47525
`results/phase6/correctness_sync_decision_log.json`; 24075
`results/phase6/correctness_sync_decision_log_optimistic_rerun.json`;
35893 `results/phase6/correctness_async_decision_log.json`. **30938 has
no source**: its run printed it and its file was replaced by the 24075
run's; it must be re-measured before anything rests on it.

**Rule, fixed before measuring.**

- *Conditions:* `off` (no log), `sync` (answer after the broker
  acknowledges the record), `async` (record queued, answer at once).
  Selected by inventory's `DECISION_LOG`.
- *Workload:* optimistic, whose sold-out answer is a plain read, so a cost
  added to it is least hidden; 500 units; 10 s per run, the first 2 s
  excluded. Stock sells out inside those 2 s, so the measured window is
  sold-out answers only, the path the log is on. Every run uses the same
  keys and the same arrival schedule (the generator has no randomness to
  seed), the inventory container is restarted before it, and stock is
  reset.
- *Rates:* from a pilot with the log `off` and the sweep's knee rule
  (median goodput < 95% of offered or p99 > 100 ms): "below" is the
  highest pilot rate at or under half the knee, "near" the highest pilot
  rate the rule calls sustained.
- *Runs:* 5 per condition per rate, order rotated A-B-C, B-C-A, C-A-B,
  A-B-C, B-C-A; 45 s cooldown between runs; a run starts only once
  processes outside the experiment use at most 0.5 cores (`bench.NoiseLimit`).
  CPU frequency and temperature need `sudo powermetrics`, which this
  session cannot run; `pmset -g therm` (thermal and performance warning
  levels) is recorded before and after every run.
- *Metrics, in the window:* p50 and p99 from intended send time (a timeout
  counts at its timeout), goodput = definite answers per second (sales,
  sold out, refusals), the generator's CPU, and the log's bytes and
  produce batches (flushes).
- *Difference:* at a rate, a condition differs from `off` in a metric only
  if |median − median(off)| > max(range, range(off)), range being max − min
  over the runs. Otherwise: no difference.
- *Durability gate:* the log is what the checker reads, so a mode that
  loses records is out however fast it is. Every request inventory
  answers over HTTP must have a record, checked per key in every run, and
  in 3 runs per mode the inventory container is killed (SIGKILL) under
  load; one answered request without a record eliminates the mode.
- *Choice:* of the modes through the gate: if `sync` shows no difference
  from `off` at both rates, ship `sync`, the only mode under which no
  answer exists without its record; if `sync` differs and `async` does
  not, ship `async`; if both differ, ship the one with the lower median
  p99 at the near rate and state its cost; if `async` fails the gate,
  ship `sync` and state its cost, whatever it is.

## After Phase 6: a result file overwritten

A run of one subtest (`-run TestCorrectStrategiesPassFlashSale/optimistic`,
asynchronous log) rewrote `results/phase2/correctness.json` with that one
strategy, and an automatic commit carried it. The synchronous run before
it had also been written there, over the Phase 5 file. The test wrote
whatever subtests ran; it now writes only when all ran and passed, and
`WriteResult` refuses to overwrite an earlier phase's file unless
`REWRITE_RESULTS` names it. Every new result file records its commit,
uncommitted files, inventory settings and retry budget (`provenance`).

Restoring the file, "nothing is lost" was said, and was wrong twice: the
Phase 5 version lacks the liveness the README reads, so the README test
stayed broken; and the cleanup as planned dropped the asynchronous run
(35893), which this file cites, from main. Both runs are now kept under
`results/phase6/`, and the README reads liveness from there.

## After Phase 6: what the decision log cost, measured

The rule above, applied by `bench/cmd/logcost` (`results/phase6/logcost`,
`summary.json` and one file per run): **ship `sync`**, "sync shows no
difference from off at either rate". It was already the default, so the
code is unchanged; a README edit describing `async`, written before the
measurement, was discarded.

Optimistic, 500 units, 10 s runs with the first 2 s excluded, every run on
a freshly started inventory (same image throughout), 5 runs per mode per
rate in rotated order. p99, median [min–max]:

| rate | off | sync | async |
|---|---|---|---|
| 4000/s | 2.89 [1.69–16.59] ms | 4.04 [2.89–4.90] ms | 2.57 [2.11–5.19] ms |
| 8000/s | 7.31 [4.70–9.78] ms | 10.28 [6.55–15.82] ms | 9.05 [4.72–12.43] ms |

Every run answered every request it was offered (goodput 4000/s and
8000/s, median and range alike), and in every `sync` and `async` run the
records equalled the requests sent. Killed under load (SIGKILL at 4 s,
4000/s, 3 runs each), `sync` answered 116404 requests and `async` 116563,
none without a record: both passed the durability gate.

What "no difference" does and does not say. `sync`'s median p99 was above
`off`'s at both rates (by 1.15 ms and 2.97 ms), but each time inside the
spread of the runs, which is what the rule asks for. A cost of that size
is not excluded; five runs on this machine cannot see it. That the
earlier comparison (6182 against 47525 timeouts at 50000/s) "showed" a
cost was the spread, as already suspected.

Async also lost no record when killed. The window in which it can, between
the answer leaving and the broker acknowledging, is a few milliseconds
wide; three kills at a fixed moment did not land in it, which is not the
same as its being closed.

How the measurement went, as it happened:

- *The pilot grid did not fit the rule.* With 2000, 4000, 8000, 16000,
  32000 the knee was 16000/s, and "below" (the highest rate at or under
  half the knee) and "near" (the highest sustained rate) were both
  8000/s. On a doubling grid they always coincide. 12000/s was added,
  which the rule allows (it fixes how rates are picked, not the grid); it
  is now logcost's default.
- *The 12000/s pilot is out of line:* p99 4525.2 ms, against 586.7 ms at
  16000/s. The host was quiet when it started (0.29 cores) and busy while
  it ran (1.19 cores, mostly `airportd`). The rule gates the start of a
  run, not its course, so it stood, and it set the knee at 12000/s: the
  rates measured were 4000/s and 8000/s. On a quiet host the knee might
  have been 16000/s and the rates 8000/s and 12000/s.
- *Host noise during runs.* Four comparison runs, all at 4000/s, ran with
  more than 0.5 cores in use outside the experiment: `sync` block 1 (1.26,
  `photolibraryd`), `off` block 1 (1.12, `mediaanalysisd`), `async` block
  1 (0.88, `photolibraryd`), `async` block 2 (0.50). The 16.59 ms `off`
  run that sets `off`'s range at 4000/s was not among them (0.47).
- *Stops.* The measurement stopped four times because the host never fell
  to 0.5 cores within 10 minutes: Photos analysis, a Python script from
  another Claude Code session, Spotlight, media analysis. It resumed from
  the files each time; nothing was measured twice.
- *Provenance.* The six pilot runs record commit 698418d, the rest
  2ba5c9e; the commits differ only in the gateway, which this measurement
  does not touch. `summary.json`'s `inventory_env` shows `DECISION_LOG=async`:
  it is the environment of the last container started, not a property of
  the summary. Each run file records its own mode.

## After Phase 6: the checker reads inventory's event log

The brief asks the checker to read "the final database state and the event
log". Until now it read the log only for sold-out decisions; reservations,
confirmations and expiries were judged from the stores alone. Now, in every
saga run, the harness reads `inventory.events` from the offsets it marked
before the load and writes it beside the history
(`results/runs/.../inventory_events.jsonl`), and `checker.CheckEventLog`
adds two checks that count towards a run passing:

- `log-no-oversell`: per SKU, the purchases the log confirmed are at most
  the initial stock. A confirmation with no reservation in the log is a
  violation of its own, since it cannot be placed against any SKU.
- `log-agrees-with-stores`: no purchase is both confirmed and expired, or
  confirmed and refused (confirm and expiry flip the same row with the same
  conditional update, so one wins); and a purchase is confirmed in the
  order store exactly when the log confirmed it.

Why the log and not only the stores: the order service acts on these
events, so a log that sold unit 501 has told it to ship that unit, whatever
the stores say after. The stores and the log can disagree only if the
outbox broke its promise that a change and its event commit together. The
relay publishes at least once, so a record seen twice is one event.

Tested first on hand-built logs (`tests/checker/eventlog_test.go`): seven
known violations each caught with the exact check expected, a clean log
passes, the same log published three times passes, and a run with no log is
SKIP, not PASS. With the oversold check disabled the test failed, so it can
fail.

Then the three saga tests, re-run with `REWRITE_RESULTS=phase3` (100/s,
2000 purchases, payment declines and ambiguous timeouts 5% each, TTL 2 s;
naive at 1000/s), on 8 CPU / 3.83 GiB Docker:

- Naive: `log-no-oversell` FAIL, "the log confirms 1090 purchases of 500
  units", beside the stores' `no-oversell` (1090 confirmed orders for 500
  units). The log saw the same oversell independently.
  `log-agrees-with-stores` passed: naive's log is faithful, it just records
  the oversell.
- naive-serializable, pessimistic, optimistic, redis, buckets: both checks
  PASS, every invariant PASS.
- Crash after commit (inventory restarted 2 times, order 5; 3 orders
  recovered by the outbox) and every message published twice (5056 records
  in the log, inventory and order each absorbed 2528 duplicates): both
  checks PASS.

Not covered: the Phase 4 chaos matrix and the Phase 5 saga benchmark were
not re-run, so their results carry no event-log verdict; the next `make
chaos` will add one per cell. The order service and payment have no event
log of their own here, and a `released` event does not say whether a unit
went back, so releases are still judged from the stores.

### The chaos matrix, re-run with the event-log checks

`make chaos ARGS=-force` with `REWRITE_RESULTS=phase4`, same settings as
Phase 4 (2000 purchases at 100/s per cell, 500 units, baseline 5% declines,
5% ambiguous charges, TTL 2 s), all 48 cells, on 8 CPU / 3.83 GiB Docker.

- The five correct strategies: 40 cells, 0 violations of any invariant or
  event-log check. 12963 purchases timed out at the client and every one
  resolved to exactly one of happened / did not happen.
- Naive: flagged in 8 of 8 cells. In the six that oversold (none, kill,
  crash-after-commit, broker-restart, duplicates, network; 501 to 1121
  confirmed for 500 units) `log-no-oversell` failed beside `no-oversell`,
  with the same count each time. Under ambiguous-payment and ttl-race it
  lost units instead (110 and 406 missing), which the log cannot see: a
  lost release leaves no event, so only `no-stuck-stock` failed, as
  expected. `log-agrees-with-stores` passed in every cell: naive's log
  tells the truth about its oversell.
- Phase 4 flagged naive in 6 of 8 cells and missed broker-restart and
  duplicates, where the race had not reached the final state; this time it
  did, with 3 and 1 lost-update witnesses. One run per cell, so whether
  naive is caught in a quiet cell is still luck, as the README says.

The README's chaos matrix now counts the event-log checks in each cell.

## After Phase 6: the sagas paper, read

refs/03 was missing since Phase 1; it is now in `refs/` (Garcia-Molina and
Salem, SIGMOD 1987, pp. 249–259, from a Cornell course page; PDFs stay
uncommitted). Read against the code, three things it says apply here:

- *A compensation undoes semantically, not by restoring the old state*
  (§1, the airline seat: cancel by subtracting one, not by storing the seat
  count from when the reservation ran, because other transactions ran in
  between). This is the release: it adds one to the stock as it is now.
  Naive's lost releases under ambiguous-payment and ttl-race are this rule
  broken: it writes back a count computed from an earlier read.
- *Forward recovery* (§5): repeat the missing step instead of compensating,
  which assumes the step eventually succeeds if retried (its footnote).
  The ambiguous charge, repeated under one idempotency key, is this.
- *Sagas on top of a DBMS* (§7): saga state must be written inside
  transactions or a crash loses it, and a process must find pending sagas
  after a restart. The order row and the payment workers that lease from it
  do both. The paper's sagas are not isolated either (§1: other
  transactions may see a partial saga's effects); here a held unit is gone
  for other buyers before its saga decides.

Cited in `saga/messages.go`, `inventory/strategy.go` and the README.

## After Phase 6: the Phase 4-6 re-run, on mains

Phases 4 to 6 were measured again after Redpanda's write caching was turned
off (1367874) and buckets-fallback was added (0931807). The run took three
sittings (2026-12-06, 12-07, 12-11) because the lid closed, the cable came
out or the host stayed busy; a lid/power watcher logged every 30 s, and the
four sweep files measured while the lid was closed on 12-06 were thrown
away and measured again. Every result file the README reads now says it
started on mains (0 of 146 on battery), and a repetition during which the
power source changed was discarded by the guard.

What changed in the README, all read from `results/`:

- Chaos matrix: 48 cells for the six correct strategies, buckets-fallback
  included, 0 violations; naive still flagged in 8 of 8 cells.
- Sweep: the knees moved down on mains, not up: pessimistic sustained
  1000/s (was 2000/s), redis and redis-reconciled 3000/s (was 4000/s),
  buckets 4000/s. The old curves were measured on battery, with the write
  cache on, so the two runs differ in more than the power source.
- Saga sweep: 5 repetitions per rate instead of 2, so no knee now rests on
  one slow point; buckets held the rule up to 400/s, the others' knees lie
  between 150/s and 300/s.
- Saga burst with the sold-out gate: every strategy answered every buyer in
  every burst; p99 stayed above 4 s.
- Gated chaos run of optimistic: all 8 faults passed.

Two fixes to the README generator came out of reading the new numbers: the
saga table's "not reached by" used the lowest top rate across strategies
rather than the strategy's own, and the power limitation said the knees
were never measured on mains, which is no longer true.

In one of the three flash-sale bursts of optimistic (2026-12-01) the
service sold 238 units and left 49763 buyers unanswered, while its other
two bursts sold 500 with no timeouts. Measured again on 2026-12-13, on
mains: all three bursts sold 500 with 0 timeouts, p99 2492.7–2856.3 ms,
sold out after 635.4–911.6 ms. Why the earlier burst stalled was not
found; the 12-01 run is in git history. Still open: buckets-fallback left
17675–19704 buyers per burst unanswered, and why was not measured.
