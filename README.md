<p align="center">
  <img src="https://raw.githubusercontent.com/just-Luka/payments-stack/main/docs/banner.svg" alt="payments-stack: a payments core in Go where every payment ends in exactly one known state" width="100%">
</p>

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

## Run it

You need Docker, `curl` and `jq`.

```sh
make up      # build the three images and start the stack; returns when everything is healthy
make demo    # walk fifteen cases through the public API, then check the ledger and the events
make down    # stop the stack and delete its volumes
```

The demo funds a new account and then sends payments whose instrument token tells the fake provider how to behave. Each line says what was expected and what happened:

```
Account acc_demo_2612131338457380, all amounts in EUR. Routing for a card payment in EUR: alpha first, then bravo.

ok     1  deposit of 1000.00                     expected and got: COMPLETED via alpha SUCCEEDED; available 1000.00, held 0.00
ok     2  withdrawal of 50.00                    expected and got: COMPLETED via alpha SUCCEEDED; available 880.00, held 70.00
ok     3  withdrawal declined, hold released     expected and got: FAILED (insufficient_funds) via alpha FAILED (insufficient_funds); available 880.00, held 70.00
ok     4  alpha cannot take it, bravo does       expected and got: COMPLETED via alpha FAILED (unsupported_instrument), then bravo SUCCEEDED; available 900.00, held 70.00
ok     5  alpha is down, bravo takes it          expected and got: COMPLETED via alpha FAILED (provider_unavailable), then bravo SUCCEEDED; available 920.00, held 70.00
ok     6  alpha hangs: unknown, then status      expected and got: COMPLETED via alpha SUCCEEDED; outcome unknown at first: yes; available 940.00, held 70.00
ok     7  webhook delivered three times          expected and got: COMPLETED via alpha SUCCEEDED; two copies dropped: yes; available 960.00, held 70.00
ok     8  webhooks in the wrong order            expected and got: COMPLETED via alpha SUCCEEDED; late "pending" recorded: yes; available 980.00, held 70.00
ok     9  "failed" after "succeeded"             expected and got: COMPLETED via alpha SUCCEEDED; contradiction recorded: yes; available 1000.00, held 70.00
ok    10  provider confirms another amount       expected and got: NEEDS_REVIEW via alpha SUCCEEDED; available 1000.00, held 70.00
ok    11  no webhook: found by status query      expected and got: COMPLETED via alpha SUCCEEDED; found by a status query: yes; available 1020.00, held 70.00
ok    12  provider never finishes a payout       expected and got: NEEDS_REVIEW via alpha ACCEPTED; available 1020.00, held 70.00
ok    13  same Idempotency-Key, same body        expected and got: HTTP 200; the first payment again: yes; available 1020.00, held 70.00
ok    14  same Idempotency-Key, other body       expected and got: HTTP 409 IDEMPOTENCY_CONFLICT; available 1020.00, held 70.00
ok    15  withdrawal above the balance           expected and got: HTTP 422 INSUFFICIENT_FUNDS; available 1020.00, held 70.00

Balances of acc_demo_2612131338457380: available 1020.00, held 70.00
ok    16  ledger sums to zero                    expected and got: EUR imbalance 0; currencies out of balance: 0
ok    17  payment events on Kafka                expected and got: 36 events for 12 payments; each numbered 1, 2, 3 in order: yes; last events: 9 completed, 1 failed, 2 needs_review

Records on payments.events.v1 since the stack started: 36
Payments in NEEDS_REVIEW in the whole system: 2 (this run left two on purpose; the alert PaymentsNeedReview fires for them)

OK: all 17 checks were as expected.
```

A few of these lines, read slowly:

- **6**: the provider did not answer in time. The attempt became `UNKNOWN`, no second provider was started, and the core asked the first provider for the status until it had an answer.
- **5**: the provider answered `503` with its own error body, which by its contract means it took nothing. Only then is the next provider of the route tried.
- **9**: a "failed" that arrives after a "succeeded" is recorded as a contradiction and changes nothing.
- **10** and **12** end in `NEEDS_REVIEW` on purpose: the provider confirmed another amount, or never finished a payout. The 70.00 that stays held from line 2 on is the payout of case 12, which is started early because it waits for the payment deadline. A person has to decide these; the system does not guess.

The script exits non-zero if anything is not as expected, so it is also the end-to-end test in CI. It takes a little over half a minute, because one case waits for the payment deadline, which the stack shortens to 30 seconds.

While the stack is up:

| What | Where |
|---|---|
| payd REST | `localhost:8180` |
| pspgw HTTP / gRPC | `localhost:8181` / `localhost:50151` |
| pspsim | `localhost:8190` |
| Prometheus | `localhost:9190` |
| Grafana (dashboard "Payments overview") | `localhost:3100` |

Ports, the demo tokens and the shortened timings are in [`.env.example`](.env.example). The tokens there are demo values for a stack that listens on your machine only.

## The rules it keeps

- **Unknown is not failure.** A timeout never fails a payment and never starts a second provider. The core asks the first provider what happened.
- **At most one live attempt per payment**, enforced by a database index.
- **Every money movement is a ledger transfer with a unique key**, written in the same transaction as the state change and its outbox row.
- **Delivery is at least once**, so every consumer drops what it has already seen.

The table "What can go wrong, and what then happens" in the [architecture document](docs/architecture.md) lists the cases one by one.

## What is in it

- **`payd`** — a payment state machine with no imports outside the standard library; routing by rule with fallback only when the first provider certainly did not take the payment; a transfer ledger where a withdrawal is held first and the hold ends exactly once; workers that claim due payments with `FOR UPDATE SKIP LOCKED` and a claim token, so two instances share the work and a crashed one loses nothing; a Kafka consumer that drops duplicates, records contradictions and sends invalid records to a dead-letter topic; an outbox for `payments.events.v1`; idempotent REST API.
- **`pspgw`** — one Go package per provider behind one interface, and one test suite every provider package must pass; webhook signatures checked in constant time; a webhook is acknowledged only after its event is in Kafka, so a broker outage makes the provider send it again instead of losing it.
- **`pspsim`** — two fake providers with different protocols, and a scenario for each failure case: decline, unsupported, down, hang, duplicate webhooks, webhooks out of order, a late contradiction, another amount, silence, and a payout that never finishes.
- **Contract** — JSON Schemas and example events in [`api/events/`](api/events/) that both services test against, and the gRPC definition in [`api/proto/`](api/proto/).
- **Operations** — a Compose stack, Prometheus with eight alert rules and tests for them, a [runbook](docs/runbooks/README.md) for each alert, a Grafana dashboard, a kustomize base for Kubernetes, graceful shutdown, structured logs, and a CI workflow that runs the unit tests, the integration tests, the manifest checks and the whole stack with the demo script.
- **Decisions and numbers** — four [decision records](docs/adr/) (the ledger lives in the core's transaction; the saga runner is written by hand; webhooks go through Kafka; unknown is not failure) and [performance notes](docs/perf.md) with the query plan of the claim query and two benchmarks.

[`docs/architecture.md`](docs/architecture.md) is the contract the code follows. It also lists the known limits.

## Tests

Go 1.27 or newer. The integration tests start PostgreSQL and Kafka in containers, so they need Docker.

```sh
make test               # unit and property tests, with the race detector; no Docker needed
make test-integration   # the same scenarios against real PostgreSQL and Kafka
make check              # build, vet, staticcheck, lint and the unit tests
```

The use cases run against two stores with one test suite: an in-memory one and PostgreSQL. A property test drives random sequences of requests, provider events, passing time and steps cut off before their commit, and checks after each step that the ledger sums to zero, that at most one attempt of a payment has not failed, that the transfers are exactly those the payment's state calls for, and that a final payment did not change. The integration tests cut Kafka off and bring it back, drop the PostgreSQL connections, stop the service in the middle of a load and start a second one, and run two instances against one database.

What is not tested: the Kubernetes manifests on a cluster, more than one Kafka broker or PostgreSQL node, and outages longer than a few minutes.

## What is not in it

A real risk check (there is a port for it and a stub behind it), reconciliation against a provider's settlement file, refunds, chargebacks, partial amounts, fees, currency conversion, real providers and card data, routing by measured success rate, tracing, and a back-office screen for payments in `NEEDS_REVIEW`.

## Related projects

If you need more than a reference, look at these first:

| Project | What it is |
|---|---|
| [juspay/hyperswitch](https://github.com/juspay/hyperswitch) | Payments orchestration platform with many provider connectors |
| [formancehq/ledger](https://github.com/formancehq/ledger) | Programmable core ledger |
| [blnkfinance/blnk](https://github.com/blnkfinance/blnk) | Ledger and financial core |
| [pgr0ss/pgledger](https://github.com/pgr0ss/pgledger) | Double-entry ledger implemented in PostgreSQL |
| [dtm-labs/dtm](https://github.com/dtm-labs/dtm) | Distributed transaction framework: saga, TCC, outbox |
| [temporalio/money-transfer-project-template-go](https://github.com/temporalio/money-transfer-project-template-go) | A money transfer with compensation on Temporal |

[`fincrime-stack`](https://github.com/just-Luka/fincrime-stack) is a sibling of this project: a risk decision service and transaction monitoring. The two can run side by side; their host ports do not overlap.

## Licence

MIT. See [LICENSE](LICENSE).
