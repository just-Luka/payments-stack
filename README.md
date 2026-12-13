# payments-stack

A small payments core in Go: deposits and withdrawals for a client account, carried out through payment providers that answer late, twice, in the wrong order, or not at all.

The aim is narrow. Every payment ends in exactly one known state, the ledger matches it, and each failure case that is listed has a test against real PostgreSQL and Kafka.

```
client ──► payd ──gRPC──► pspgw ──HTTP──► provider (pspsim)
            │   ▲            │                 │
            ▼   │            │◄─── webhook ────┘
        PostgreSQL           ▼
            │        Kafka: psp.events.v1 ──► payd
            └─► Kafka: payments.events.v1 (outbox)
```

| Part | What it is |
|---|---|
| `payd` | The payments core: payment state machine, routing with fallback, a transfer ledger and an outbox, all in PostgreSQL |
| `pspgw` | The provider gateway: one Go package per provider, webhook signature checks, one normalised event to Kafka |
| `pspsim` | A test tool: two fake providers with different protocols and a scenario for each failure case |

## Status

Work in progress. In the repository today:

- the contract: [`docs/architecture.md`](docs/architecture.md), the event schemas in `api/events/` and the gRPC definition in `api/proto/`;
- `pspgw` and `pspsim`, complete, with their images;
- the core of `payd`: state machine, ledger, PostgreSQL store, use cases and HTTP API, with unit tests, a property test and integration tests against PostgreSQL.

Not here yet: the workers and the Kafka adapters that make `payd` a running service, the Compose stack with a demo script, dashboards and alert rules, and CI.

## The rules it keeps

- **Unknown is not failure.** A timeout never fails a payment and never starts a second provider. The core asks the first provider what happened.
- **At most one live attempt per payment**, enforced by a database index.
- **Every money movement is a ledger transfer with a unique key**, written in the same transaction as the state change and its outbox row.
- **Delivery is at least once**, so every consumer drops what it has already seen.

The table "What can go wrong, and what then happens" in the architecture document lists the cases one by one.

## Run the tests

Go 1.27 or newer. The integration tests start PostgreSQL and Kafka in containers, so they need Docker.

```sh
make test               # unit tests, with the race detector
make test-integration   # the same scenarios against real PostgreSQL and Kafka
```

## Licence

MIT
