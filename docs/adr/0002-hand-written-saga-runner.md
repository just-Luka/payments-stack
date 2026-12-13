# 2. A hand-written saga runner, not a workflow engine

Status: accepted

## Context

A payment is a process that runs for seconds to minutes, crosses a network call to a provider, and has to survive a restart at any point. Something must remember where each payment is, wake it up when it is due, retry what can be retried and make sure two workers do not act on one payment at the same time.

A workflow engine such as Temporal does exactly this. So does a table and a loop.

## Decision

The saga is a state machine written as a pure function (`internal/domain`): state and event in, new state and a list of effects out. A runner executes the effects. Where a payment is, and when it is next due, are columns on the payment row.

A worker takes a due payment with `SELECT … FOR UPDATE SKIP LOCKED` and stamps it with `claimed_until` from the database clock, in a short transaction. It calls the gateway with no transaction open. It stores the result in a second transaction that first checks the claim is still its own. A retry is not a sleep: it is a later due time on the row.

## Consequences

- One piece of infrastructure fewer. Everything needed to see why a payment is where it is sits in two tables that can be queried with SQL.
- The state machine can be tested as a table of (state, event) pairs and with generated sequences, with no database and no clock.
- The runner is code this project has to get right: the claim, the lease length, the check before the second write, back-off, shutdown. Each of these has a test, and each is a place a workflow engine would have covered.
- A worker that stalls longer than its lease loses the claim. Another worker repeats the step. This is safe only because every step is idempotent: `Initiate` carries the attempt id, a transfer has a unique key.
- Idempotence does not cover one case. By the time a stalled worker wakes up, the other worker may have moved the payment on to the next provider, and a call the first worker still sends would reach a provider the payment has left. So a worker checks on its own clock, before each call, that at least the time limit of a call is left of its claim, and calls nothing otherwise. That narrows the gap to a pause between the check and the sending of the request. It does not close it.
- There is no view of running payments beyond SQL and the metrics, no versioning of running flows, and no timers finer than the polling interval.

## What a workflow engine would replace

The claim query, the lease, the due-time column, the retry schedule and the sweeper would go. The saga would be a function with activities, and the engine would persist its progress.

It would not replace the ledger's unique keys, the idempotency key at the provider, the inbox for provider events, or the rule that a timeout is not a failure. An engine retries an activity; whether repeating it is safe is still the activity's business.

For a team that already runs such an engine, using it is the better choice. This project does not, because the point here is to show the mechanism.

## Alternatives considered

- **Temporal.** See above.
- **Driving the saga from Kafka messages only.** Each step publishes the next. Then a retry with back-off needs delay topics, and "which payments are stuck" has no single place to ask.
- **Holding a transaction open across the provider call.** The simplest code, and it ties up a database connection and row locks for as long as a provider is slow.
