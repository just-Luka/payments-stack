# Performance notes

Two things are measured here: what one index is worth to the query the saga workers run most, and how fast the two hottest use cases are against a real PostgreSQL. The numbers come from one laptop on one day. They show the shape of the costs, not what a deployment will do.

## The claim query and its index

Every idle saga worker asks the same question several times a second: is there a payment whose next action is due and that nobody holds? The answer must be quick when the table is large and almost nothing is due, which is the normal case.

The query picks one due payment with `FOR UPDATE SKIP LOCKED` and stamps it with a claim. The index behind it is partial, so it holds only payments that still have something to do:

```sql
CREATE INDEX payment_due ON payments.payment (next_action_at) WHERE next_action_at IS NOT NULL;
```

The test `TestTheClaimQueryIsAnsweredFromItsIndex` (in `payd/internal/adapters/pgstore/plan_integration_test.go`) fills a table with 200,000 payments, of which 2,000 are open and 20 are due, runs `VACUUM (ANALYZE)`, and asks PostgreSQL 18.7 for the plan twice: with the index, and with the index dropped inside a transaction that is rolled back. It fails if the first plan does not use the index. Both runs below are the second run of each, with a warm cache.

With the index:

```
Update on payment  (actual time=0.054..0.055 rows=1.00 loops=1)
  Buffers: shared hit=11
  CTE due
    ->  Limit  (actual time=0.009..0.009 rows=1.00 loops=1)
          ->  LockRows  (actual time=0.008..0.008 rows=1.00 loops=1)
                ->  Index Scan using payment_due on payment payment_1  (actual time=0.006..0.006 rows=1.00 loops=1)
                      Index Cond: ((next_action_at IS NOT NULL) AND (next_action_at <= now()))
                      Filter: ((claimed_until IS NULL) OR (claimed_until < now()))
                      Buffers: shared hit=3
  ->  Nested Loop  (actual time=0.016..0.017 rows=1.00 loops=1)
        ->  CTE Scan on due  (actual time=0.010..0.010 rows=1.00 loops=1)
        ->  Index Scan using payment_pkey on payment  (actual time=0.005..0.005 rows=1.00 loops=1)
              Index Cond: (id = due.due_id)
Planning Time: 0.075 ms
Execution Time: 0.080 ms
```

Without it:

```
Update on payment  (actual time=16.844..16.846 rows=1.00 loops=1)
  Buffers: shared hit=4324
  CTE due
    ->  Limit  (actual time=16.703..16.703 rows=1.00 loops=1)
          ->  LockRows  (actual time=16.702..16.702 rows=1.00 loops=1)
                ->  Sort  (actual time=16.696..16.697 rows=1.00 loops=1)
                      Sort Key: payment_1.next_action_at
                      ->  Seq Scan on payment payment_1  (actual time=16.685..16.688 rows=20.00 loops=1)
                            Filter: ((next_action_at IS NOT NULL) AND (next_action_at <= now()) AND ((claimed_until IS NULL) OR (claimed_until < now())))
                            Rows Removed by Filter: 199980
                            Buffers: shared hit=4316
  ->  Nested Loop  (actual time=16.763..16.764 rows=1.00 loops=1)
        ->  CTE Scan on due  (actual time=16.708..16.709 rows=1.00 loops=1)
        ->  Index Scan using payment_pkey on payment  (actual time=0.051..0.051 rows=1.00 loops=1)
              Index Cond: (id = due.due_id)
Planning Time: 0.154 ms
Execution Time: 16.889 ms
```

(Cost estimates and a few lines are cut for width; run the test with `-v` for the full output.)

11 buffers and 0.08 ms against 4,324 buffers and 16.9 ms: about two hundred times. Without the index every idle poll reads the whole table, and the cost grows with every payment ever made. With it the cost follows the number of payments that are open.

Not checked: the plan of the outbox claim, whose "only the earliest unsent row of a payment" rule is a `NOT EXISTS`, with a large backlog.

## Two benchmarks

`BenchmarkCreateDeposit` creates a deposit through the use case. `BenchmarkApplyProviderEvent` applies a provider's success event: inbox row, state change, ledger transfer, history and outbox rows in one transaction. Both are in `payd/internal/app/bench_integration_test.go`.

```sh
go test -tags=integration -run '^$' -bench . -benchtime 2000x -count=1 ./payd/internal/app/
```

```
BenchmarkCreateDeposit/serial-10            2000   1486620 ns/op
BenchmarkCreateDeposit/parallel-10          2000    356270 ns/op
BenchmarkApplyProviderEvent/serial-10       2000   4392125 ns/op
BenchmarkApplyProviderEvent/parallel-10     2000   2150345 ns/op
```

That is about 670 creates a second one after the other and 2,800 with ten at once; about 230 applied events a second one after the other and 465 with ten at once.

Read them with these conditions in mind:

- One run of 2,000 iterations each. There is no variance figure.
- A ten-core ARM laptop that was busy with other work at the time.
- PostgreSQL 18.7 in a container, data in memory (`tmpfs`), `synchronous_commit=off` and `full_page_writes=off`. The numbers measure the code and its statements, not a disk. With durable commits they will be lower.
- A pool of 16 connections; payments spread over 512 client accounts.

The parallel event run gains only about twice over the serial one. The likely reason is in the ledger: every settlement in the benchmark updates the balance row of the same provider clearing account, so settlements for one provider and currency queue behind one row lock. This was not measured (no lock-wait figures were taken). If it holds, it is the first limit a real load would meet, and the usual answers are to keep the clearing balance as a sum over transfers instead of a row, or to split it into several rows.
