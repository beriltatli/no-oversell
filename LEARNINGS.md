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
