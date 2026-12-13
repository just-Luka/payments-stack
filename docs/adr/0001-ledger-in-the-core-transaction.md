# 1. The ledger lives in the core's database transaction

Status: accepted

## Context

A payment that completes must change three things: the payment's state, the client's balance, and the list of events other systems will read. If any one of them can change without the others, the system can show a completed deposit with no money, or money with no payment behind it.

A common design puts the ledger in its own service with its own database. Then a completed deposit needs a call across the network between two commits, and something has to repair the cases where one commit happened and the other did not.

## Decision

The ledger is a package inside `payd` (`internal/ledger`) with its own schema (`ledger`) in the same PostgreSQL database. The rest of the code reaches it only through a Go interface. A state change, its ledger transfer and its outbox row are written in one database transaction.

Three things in the database keep the ledger right even if the Go code is wrong:

- a unique key on (`payment_id`, `kind`), so one payment can settle once, hold once and release once;
- a conditional debit with a `CHECK` constraint behind it, so a client account cannot go below zero;
- balances stored on the account row and changed in the same transaction as the transfer row, with the two rows locked in ascending id.

## Consequences

- There is no state in which a payment is `COMPLETED` and the money has not moved, and no code that repairs such a state.
- The ledger cannot be scaled or deployed apart from the core. For this system's size that costs nothing. If it ever had to be split, the Go interface is the seam, and the split would need the repair logic this decision avoids.
- Other services must not write to the `ledger` schema. Nothing enforces this beyond the database role they are given.
- A long transaction in the core holds ledger row locks. Transactions are kept short for that reason: no network call is made while one is open.

## Alternatives considered

- **A ledger service called over the network.** Needs a second saga step with compensation and a reconciliation job between the two databases. More parts to get wrong, for a separation this system does not need.
- **Computing balances from the transfer rows on every read.** Simple and always consistent, but a withdrawal check would have to sum an account's history under a lock. A stored balance with a conditional update does the same check on one row.
- **An existing ledger product.** A sound choice for a real company. Here the ledger is small, and writing it shows how its guarantees are made.
