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
