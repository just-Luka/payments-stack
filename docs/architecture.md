# Architecture

This document is the contract between the parts. Code follows it; when code and this document disagree, one of them has a bug.

## What the system does

It moves money for a client account: a deposit comes in through a payment provider, a withdrawal goes out through one. Providers are slow, answer late or twice, and sometimes do not answer at all. The system's job is to end every payment in exactly one known state, with the ledger matching it.

```
client ──► payd (Go) ──gRPC──► pspgw (Go) ──HTTP──► provider (pspsim in this repository)
            │   ▲                  │                    │
            ▼   │                  │◄──── webhook ──────┘
        PostgreSQL                 ▼
            │              Kafka: psp.events.v1 ──► payd
            └─► Kafka: payments.events.v1 (outbox)
```

| Part | Job | State |
|---|---|---|
| `payd` | The payments core. Accepts deposits and withdrawals. Owns the payment state machine, the attempts, the routing decision and the ledger. Consumes provider events. Publishes payment events through an outbox. | PostgreSQL |
| `pspgw` | The provider gateway. The only code that knows a provider's protocol. Starts a payment at a provider and asks for its status. Receives provider webhooks, verifies their signatures and publishes one normalised event. | none |
| `pspsim` | A test tool, not a product: two fake providers, `alpha` and `bravo`, with different request shapes, status words and webhook signature schemes. | memory |

Provider protocol code changes for other reasons, and at another pace, than money state. That is why the gateway is its own service. The ledger is not: inside `payd` it is its own package and its own database schema, reached only through a Go interface, so that a state change, its ledger transfer and its outbox row commit in one database transaction.

## Rules that hold everywhere

- **Money** is an integer number of minor units (`amount_minor`, for example cents) plus an ISO 4217 code. No floating point anywhere. One payment has one currency.
- **Time** is UTC, RFC 3339 with a `Z` suffix on the wire. Deadlines and claims use the database clock, not the process clock.
- **Identifiers** are UUIDs unless stated. A client `account_id` is 1 to 64 characters of `[A-Za-z0-9_-]`.
- **Instruments** are opaque tokens. A card number or an IBAN never enters this system.
- **Unknown is not failure.** A timeout never makes a payment fail. Only a provider's own answer does.
- **At most one live attempt per payment.** A second provider is tried only after the first has definitely failed. The database enforces a stronger form: a partial unique index allows one attempt per payment that is not `FAILED`, and one attempt per provider and payment.
- **Delivery is at least once.** Every consumer is idempotent on `event_id`.
- **Every money movement is a ledger transfer** with a unique key, so asking twice moves money once.

## Ledger

Schema `ledger`, tables `account` and `transfer`. This is a two-sided transfer ledger, not an accountant's chart of accounts.

Accounts: per client and currency one `available` and one `held`; per provider and currency one `clearing`. Client accounts cannot go below zero. Provider clearing accounts can. The sum of all balances in one currency is always zero.

One row per transfer: `from_account`, `to_account`, `amount_minor`, `currency`, `kind`, `payment_id`, unique on (`payment_id`, `kind`). Balances are kept on `account` and changed in the same transaction as the transfer row. A debit of a client account is a conditional update (`… WHERE balance_minor >= amount`) with a `CHECK` constraint behind it. The rows of two accounts are always locked in ascending account id, so two transfers cannot deadlock. Accounts are created on first use.

Asking for the same transfer again answers "already there" and changes nothing; the same kind with other data for the same payment is an error. A settlement or a release needs this payment's own open hold of the same amount, and a second partial unique index lets a hold end exactly once: a payment can have a `WITHDRAWAL_SETTLE` or a `WITHDRAWAL_RELEASE`, never both.

| Transfer kind | From | To | When |
|---|---|---|---|
| `DEPOSIT_SETTLE` | provider clearing | client available | the provider confirmed a deposit |
| `WITHDRAWAL_HOLD` | client available | client held | a withdrawal is accepted |
| `WITHDRAWAL_SETTLE` | client held | provider clearing | the provider confirmed the payout |
| `WITHDRAWAL_RELEASE` | client held | client available | the payout failed for good |

## `payd`: the payments core

### API

REST, port `8080`. Callers authenticate with a bearer token from the environment (`PAYD_API_TOKENS`, comma-separated, each at least 16 characters). Health, readiness and metrics need no token.

| Method and path | Does |
|---|---|
| `POST /v1/payments` | Create a deposit or a withdrawal. Header `Idempotency-Key` is required (1 to 128 visible ASCII characters). Answers `202` with the payment. |
| `GET /v1/payments/{id}` | The payment, its attempts with the routing reason of each, and its history. |
| `GET /v1/accounts/{account_id}/balances` | `{"account_id", "balances": [{"currency", "available_minor", "held_minor"}]}`. An account exists once it has a ledger account. |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Liveness; readiness (PostgreSQL, Kafka and the gateway answer); Prometheus metrics. |

Create request:

| Field | Type | Rule |
|---|---|---|
| `account_id` | string | required, 1 to 64 characters of `[A-Za-z0-9_-]` |
| `direction` | enum | `DEPOSIT` or `WITHDRAWAL` |
| `amount_minor` | integer | 1 to 1000000000000000 (10^15) |
| `currency` | string | three upper-case letters |
| `method` | enum | `CARD`, `BANK_TRANSFER` or `EWALLET` |
| `instrument_token` | string | required, 8 to 128 visible ASCII characters; never returned and never logged in full |

Payment in responses: `id`, `account_id`, `direction`, `amount_minor`, `currency`, `method`, `state`, `failure_code` (when failed), `created_at`, `updated_at`; on `GET` also `attempts[]` (`id`, `provider`, `state`, `routing_reason`, `provider_ref`, `failure_code`, `created_at`) and `history[]` (`at`, `type`, `detail`).

| Case | Status | `code` |
|---|---|---|
| a new payment | `202` | |
| the same `Idempotency-Key` with the same body, also when many copies arrive at once | `200` with the stored payment | |
| invalid input (the first failing field is named), missing `Idempotency-Key` | `400` | `INVALID_ARGUMENT` |
| missing or wrong token | `401` | `UNAUTHENTICATED` |
| unknown payment or account, or an id of the wrong form | `404` | `NOT_FOUND` |
| a method the path does not have | `405` with `Allow` | `METHOD_NOT_ALLOWED` |
| the same `Idempotency-Key` with a different body | `409` | `IDEMPOTENCY_CONFLICT` |
| a body over 64 KiB | `413` | `PAYLOAD_TOO_LARGE` |
| a body that is not JSON by its content type | `415` | `UNSUPPORTED_MEDIA_TYPE` |
| a withdrawal without enough available funds; nothing is stored | `422` | `INSUFFICIENT_FUNDS` |
| no route for this method and currency; nothing is stored | `422` | `NO_ROUTE` |
| PostgreSQL unreachable | `503` with `Retry-After` | `UNAVAILABLE` |

Error bodies are `{"error":{"code","message","field"}}`.

Input is read strictly: field names must match in case, a field given twice or a field the API does not know is refused, and the body must be valid UTF-8.

The `Idempotency-Key` is unique for the whole service, not per account. A request that stores nothing (`400`, `422`) does not use up its key. A repeat is recognised before the route is looked up, so it is answered from what is stored even if the routing table has changed since.

`failure_code` is set only on a `FAILED` payment. The core's own codes are `risk_refused`, `no_route`, `declined`, `failed`, `provider_unavailable` and `not_found_at_provider`; otherwise it is the provider's code.

For a withdrawal the payment row and the `WITHDRAWAL_HOLD` transfer are written in one transaction. `POST` never calls a provider: it stores the payment and returns; the saga runner does the rest.

### The saga

Payment states: `CREATED`, `PROCESSING`, `COMPLETED`, `FAILED`, `NEEDS_REVIEW`. The last three are final and never change.

Attempt states: `INITIATING` (the row is written before the provider is called), `ACCEPTED`, `UNKNOWN`, `SUCCEEDED`, `FAILED`.

| Step | Deposit | Withdrawal |
|---|---|---|
| 1 Create | store the payment | store the payment and hold the funds, in one transaction |
| 2 Risk check | ask the `RiskChecker` port (always allows in this version). A refusal fails the payment with `risk_refused`. No answer is not a refusal: the check is asked again | the same; a refusal also releases the hold |
| 3 Route | pick the first provider of the route for (method, currency) that has not failed for this payment; store the choice and its reason on a new attempt | the same |
| 4 Initiate | `Initiate` at the gateway, with the attempt id | the same |
| 5 Wait | for a provider event from Kafka, or for the sweeper's status query | the same |
| 6 Finish | success: `DEPOSIT_SETTLE`, `COMPLETED`. Failure: next provider, or `FAILED` | success: `WITHDRAWAL_SETTLE`, `COMPLETED`. Failure: next provider, or `WITHDRAWAL_RELEASE` and `FAILED` |

The state machine is a pure function in `internal/domain`: state and event in, new state and a list of effects out. The runner executes effects.

A worker claims a due payment in a short transaction (`FOR UPDATE SKIP LOCKED`, a `claimed_until` stamp from the database clock and a fresh `claim_token`), calls the gateway with no transaction open, then stores the result in a second transaction that checks the token is still on the row. The token is what is checked, not the time: a claim that has run out but was not taken over is still its owner's. A worker whose claim was taken over stores nothing. Before each call the worker also checks on its own clock that at least the time limit of a call (`PAYD_CALL_TIMEOUT`) is left of its claim; if not, it calls nothing and leaves the claim to run out. If an answer cannot be stored, the claim is left to run out (one minute by default) before anyone calls again.

Every payment that is not final has a `next_action_at`. Retries, status questions and the deadline are all such times, and the same claim query finds them; nothing sleeps.

How a gateway answer is read:

| Answer to `Initiate` | Attempt becomes | Then |
|---|---|---|
| `ACCEPTED` | `ACCEPTED` | wait for the event |
| `DECLINED`, `retryable_elsewhere` true | `FAILED` | next provider of the route, or `FAILED` if none is left |
| `DECLINED`, `retryable_elsewhere` false | `FAILED` | the payment is `FAILED` |
| `UNAVAILABLE` | stays `INITIATING` | retry with back-off and jitter (4 tries by default, 0.5 s doubling to 8 s); then the attempt is `FAILED` and the next provider is tried. One exception: if an earlier call for this attempt was sent and its answer was never stored (a crash, a lost claim), the provider may have taken it, so the attempt becomes `UNKNOWN` and the status is asked first. The gateway client reads `UNAVAILABLE` as "not taken" only when the answer carries the gateway's mark in its trailers (`x-pspgw-status: not-taken`), or when the call was never sent because there was no connection to the gateway. Every other `UNAVAILABLE` is an unknown outcome: the gRPC library reports a connection that broke after the call was sent with the same code, also when the gateway had already begun its answer |
| `DEADLINE_EXCEEDED`, any other error | `UNKNOWN` | ask `GetStatus` until there is an answer or the deadline passes |

How a status answer is read: `SUCCEEDED` and `FAILED` are applied like the provider event would be. `PENDING` means keep waiting, and for an attempt that is `UNKNOWN` or still `INITIATING` it also proves the provider has it, so the attempt becomes `ACCEPTED`. `NOT_FOUND` for an attempt that is `UNKNOWN` is believed only when the attempt has been `UNKNOWN` for at least `PAYD_NOT_FOUND_AFTER` (default 30 s). A request can still be in a queue or on its way when the first question is answered, and a provider that took it a moment later would be paid next to the one tried after it. Before that time the answer is written to the history and the question is asked again. From that time on it is read as "the provider never took it": the attempt is `FAILED` with `not_found_at_provider`, and the next provider of the route is tried. For an `ACCEPTED` attempt `NOT_FOUND` changes nothing and the question is asked again.

**Sweeping** is part of the saga runner, not a process of its own. An `ACCEPTED` attempt is asked for its status after `PAYD_STATUS_AFTER` (default 30 s); an `UNKNOWN` one after 2 s, doubling up to the same value, and after a `NOT_FOUND` that came too early no later than the moment from which it counts. A payment that is still not final at its deadline (`PAYD_PAYMENT_DEADLINE`, default 15 minutes after creation) becomes `NEEDS_REVIEW`: funds that were held stay held, and a person decides. An attempt of a payment in `NEEDS_REVIEW` still records the provider's later word, so the person sees it; no money moves and the payment stays in review.

A status question can overtake the provider's event, for example when the consumer is behind or has just restarted. The status answer carries no amount. So a payment whose event would have shown another amount can be completed from the status answer before that event is read; the event then arrives for a final payment and is recorded as a contradiction. In the same way a late failure that the status question sees before the earlier success was consumed makes the payment fall back, and the first provider's success then arrives for an attempt that is no longer live: the payment ends in `NEEDS_REVIEW`. Both are safe in the sense of this document (nothing is paid twice, a person sees the disagreement), and both are limits: see "Known limits".

**Routing** is a fixed, versioned list in `payd/routing/routes.json`: for each (method, currency) an ordered list of providers. The reason stored on an attempt says which rule chose the provider and why earlier ones were skipped.

### Provider events

`payd` consumes `psp.events.v1` in consumer group `payd`. For each record, in one database transaction:

1. Parse and validate. A record that can never be processed goes to `psp.events.v1.dlt` with reason headers, as it was. An event for a payment that does not exist is such a record.
2. Insert `event_id` into `inbox`. If it was already there, stop: it is a duplicate.
3. Lock the payment row. Feed the event to the state machine. Write the new state, the ledger transfer, the history row and the outbox row.

The offset is committed after the transaction. A failure that is not the record's fault (PostgreSQL down) is retried without end and no offset is committed; the record is never dead-lettered for it. A dead-letter publish that fails blocks the commit too, so an invalid record is never dropped silently. The consumer is stricter than the schema in two corners: `schema_version` must be the integer `1`, and a string that contains U+0000 is refused.

Events of one payment can arrive in any order and more than once:

| Event | State | What happens |
|---|---|---|
| `PENDING` | `PROCESSING`, for the payment's attempt while it is `INITIATING` or `UNKNOWN` | recorded; the attempt becomes `ACCEPTED`, because the event proves the provider has it, as a `PENDING` status answer does |
| `PENDING` | anything else | recorded; nothing else |
| `SUCCEEDED` | `PROCESSING`, amount and currency match | settle, `COMPLETED` |
| `SUCCEEDED` | `PROCESSING`, amount or currency differ | the attempt is `SUCCEEDED`, the payment `NEEDS_REVIEW`; nothing is settled; counted as a contradiction |
| `FAILED` | `PROCESSING` | attempt `FAILED`; next provider or `FAILED` |
| `SUCCEEDED` or `FAILED` | already final | recorded in the history as a contradiction if it disagrees with the final state, and counted. Nothing is reversed. |
| any | for an attempt that is not the payment's live attempt, or under another provider's name than the attempt's | recorded and counted as a contradiction; a success for such an attempt while the payment is not final moves the payment to `NEEDS_REVIEW` |

### Outbox

Every state change of a payment writes a row to `outbox` in the same transaction. A relay claims the oldest pending rows of payments that have no row under a live claim, publishes with no transaction open, one row per payment at a time, marks the acknowledged rows sent and releases the rest. Several relays can run together. One payment's events stay in order; an event can be published twice, never lost. Only the earliest unsent row of a payment can be claimed. A relay's claim carries a token, and marking rows sent or releasing them needs it, so a relay whose claim was taken over cannot mark a row the new owner is still sending. History rows and outbox rows are numbered per payment by counters on the payment row, so a step that runs twice writes each row once. Marking rows sent and releasing them is retried a few times within one pass, so one lost database connection does not leave rows claimed until the claim runs out. After a stop signal the relay sends what is left in the outbox, within its grace time. On the topic, a second copy of an event can follow a later event of the same payment when two relays overlap; the order of first occurrences per payment is kept.

### Code layout

```
payd/
  cmd/payd/              wiring and main
  internal/domain/       Payment, Attempt, state machine, routing, money: standard library only
  internal/ledger/       accounts and transfers behind one interface; its own SQL
  internal/app/          use cases and ports: PaymentStore, Ledger, ProviderGateway, RiskChecker, Outbox, Metrics, Clock
  internal/adapters/     httpapi, pgstore, gatewayclient (gRPC), kafkain, kafkaout, metrics,
                         and memstore: the in-memory model the property test runs on
  internal/worker/       saga runner, outbox relay, gauge refresher
  internal/server/       config, checks at start, wiring and Run, so tests can start the whole service
  internal/auth/         bearer tokens
  internal/apptest/      fakes for tests: a scripted gateway, a clock, counting metrics
  migrations/            numbered SQL files, applied at start under an advisory lock
  routing/routes.json
```

Dependencies point inwards: `adapters, worker → app → domain`. SQL is written by hand with `pgx`.

### Metrics

`payd_payments_total{direction,state}`; `payd_attempts_total{provider,outcome}`; `payd_saga_step_duration_seconds{step}`; `payd_provider_events_total{result}` with `result` in `applied`, `duplicate`, `contradiction`, `invalid`; `payd_outbox_pending`; `payd_outbox_oldest_age_seconds`; `payd_payments_needs_review` (gauge); `payd_ledger_imbalance_minor{currency}` (a periodic check that balances sum to zero); `payd_consume_failures_total` (failed attempts on a record, including a dead-letter publish that failed). The `outcome` of `payd_attempts_total` is the attempt's state in lower case; the steps of `payd_saga_step_duration_seconds` are `risk_check`, `initiate` and `status`.

### Configuration and shutdown

| Variable | Default | Rule |
|---|---|---|
| `PAYD_HTTP_ADDR` | `:8080` | |
| `PAYD_API_TOKENS` | required | comma-separated, each at least 16 characters |
| `PAYD_DATABASE_URL` | required | PostgreSQL URL |
| `PAYD_KAFKA_BROKERS` | `localhost:9092` | comma-separated |
| `PAYD_PROVIDER_EVENTS_TOPIC`, `PAYD_PROVIDER_EVENTS_DLT`, `PAYD_PAYMENT_EVENTS_TOPIC` | `psp.events.v1`, `psp.events.v1.dlt`, `payments.events.v1` | the three must differ |
| `PAYD_CONSUMER_GROUP` | `payd` | |
| `PAYD_GATEWAY_ADDR`, `PAYD_GATEWAY_TOKEN` | `localhost:50051`, required | |
| `PAYD_STATUS_AFTER`, `PAYD_PAYMENT_DEADLINE` | `30s`, `15m` | |
| `PAYD_NOT_FOUND_AFTER` | `30s` | how long an attempt must have been `UNKNOWN` before a provider's `NOT_FOUND` is believed. It must be longer than the gateway's `PSPGW_PROVIDER_TIMEOUT`, with a margin for what a provider may still do with a request after that. At or above the payment deadline no `NOT_FOUND` for an unknown attempt is ever believed: such a payment goes to review at its deadline |
| `PAYD_WORKERS` | `4` | 1 to 256 |
| `PAYD_CALL_TIMEOUT`, `PAYD_CLAIM_TTL` | `10s`, `1m` | the claim is at least the call timeout plus 2 s |
| `PAYD_POLL_INTERVAL`, `PAYD_PUBLISH_TIMEOUT` | `200ms`, `5s` | |
| `PAYD_SHUTDOWN_TIMEOUT`, `PAYD_DRAIN_DELAY` | `25s`, `0s` | the shutdown time is at least the call timeout plus 4 s |
| `PAYD_LOG_LEVEL` | `info` | |

Every fault in the configuration is named at start, and a value given as zero is a fault, not a request for the default. The service applies its migrations and checks that PostgreSQL answers before it listens; if PostgreSQL does not answer it exits, and whatever runs it starts it again.

On a stop signal: readiness fails, the drain delay passes, the HTTP server stops, the saga workers stop claiming, finish the call they are in, store its answer, release the claim and start no further call, the consumer stops, the relay sends what is left, then the clients and the pool close. What is still running at `PAYD_SHUTDOWN_TIMEOUT` is cut off; its claims run out and another instance repeats the steps.

### Known limits

- A status answer has no amount, so the amount check depends on the provider event being read first (see the saga section).
- `/readyz` is true before the consumer has its partitions.
- `payd` reads `UNAVAILABLE` as "not taken" only with the gateway's mark. A gateway built before the mark existed sends none, so every such answer is read as unknown and those payments wait for a status answer instead of falling back. Update the gateway before `payd`.
- `PAYD_NOT_FOUND_AFTER` is a judgement, not a proof. A provider that takes a request later than that after the call for it ended, and had answered `NOT_FOUND` until then, can still be paid next to the provider tried after it. The time has to cover the longest a provider may hold a request it has not yet recorded.
- A worker checks its claim on the monotonic clock of its process. That clock may not count the time a whole machine was suspended, so a worker frozen that way can still call after its claim ran out.
- No TLS or SASL options for Kafka or the gateway. No per-step time limit against a database connection that accepts and never answers.
- Tested with one Kafka broker and one PostgreSQL node.
- A gateway that cannot be reached for more than a few seconds fails the payments started during it with `provider_unavailable`: each provider of the route is tried four times in about three and a half seconds and then given up. Those calls were never sent, so no provider was asked and no money moves: this is safe, but it is not kind. A call that was on its way when the gateway went away is different: its outcome is unknown, so the status is asked first, as soon as the gateway is back, and the payment falls back only on the provider's own word. Attempts a provider had already accepted wait and finish then too.
- The limit on `amount_minor` bounds one payment, not a balance. A balance that would pass the largest 64-bit integer (more than nine thousand payments of the largest amount on one account, or on one provider's clearing account) makes the booking fail on every try; the consumer then retries that event without end and its partition waits.
- The check behind `payd_ledger_imbalance_minor` sums every ledger account every five seconds, on every instance. That is fine for a demo and too much for a large ledger.
- Rows in `payments.inbox` are never removed, so the table grows with every provider event.

## `pspgw`: the provider gateway

gRPC, port `50051`: `provider.v1.GatewayService` (`api/proto/provider/v1/gateway.proto`) with `Initiate` and `GetStatus`, plus `grpc.health.v1.Health`. A bearer token is required (`PSPGW_API_TOKENS`); `Health/Check` is open. There is no reflection.

Request fields are checked in the order of the proto file and the first fault is returned as `INVALID_ARGUMENT` with a `BadRequest` detail. UUIDs are accepted in either case and used in lower case. A provider name of the wrong form is `INVALID_ARGUMENT`; a well-formed name the gateway does not know is `NOT_FOUND`.

HTTP, port `8081`: `POST /webhooks/{provider}`, `/healthz`, `/readyz`, `/metrics`. Readiness checks Kafka only: the topic must exist, and the gateway never creates it. A provider that is down does not make the gateway unready.

A provider is one Go package behind one interface (`Initiate`, `Status`, `ParseWebhook`). Each package turns the gateway's request into the provider's own shape and the provider's answers, status words and decline reasons into the gateway's.

The gRPC status is part of the contract:

- `UNAVAILABLE`: the provider did not take the request. Either no connection was obtained (refused, a name that does not resolve, time ran out before a connection existed), or the provider answered `503` with its own error body. Safe to retry or to fall back. The gateway marks this answer with the trailer `x-pspgw-status: not-taken`. The gRPC library and a proxy can produce `UNAVAILABLE` too, for a call the gateway had already passed on, and theirs has no mark: a caller must read only a marked `UNAVAILABLE` as "not taken". A caller cannot see whether a provider read a request before answering `503`, so the rule is that the provider's own `503` means nothing was taken, and a provider package may map it this way only where the provider keeps to it. A `503` without that body may come from a load balancer or a proxy that had already passed the request on, so it is read as unknown.
- `DEADLINE_EXCEEDED`: the request may have reached the provider. The outcome is unknown. Every other failure after a connection existed is read the same way: a timeout, a broken or cut answer, any `4xx` or `5xx` other than the provider's own `503`, a `409` for a reused idempotency key with other data, an answer that belongs to another attempt.
- `INVALID_ARGUMENT`, `NOT_FOUND` (unknown provider), `UNAUTHENTICATED` as usual.

`Initiate` sends `attempt_id` to the provider as its idempotency key. Calls to a provider have a time limit (`PSPGW_PROVIDER_TIMEOUT`, default 5 s). The gateway keeps no state, so `payment_id` travels to the provider and comes back in its webhooks (`alpha`: `metadata.payment_id`; `bravo`: `orderId`).

Decline codes are `insufficient_funds`, `declined`, `invalid_instrument`, `unsupported_instrument`, `unsupported_currency`, `provider_error` and `unknown`. A provider code the adapter does not know becomes `unknown`. `retryable_elsewhere` is true only for `unsupported_instrument` and `unsupported_currency`.

`bravo` takes amounts as decimal strings with two places. The adapter converts on digits, never through floating point, and declines a currency whose minor unit is not one hundredth as `unsupported_currency` without calling the provider.

**Webhooks.** The signature and its timestamp are checked first: HMAC-SHA-256 with a per-provider secret, compared in constant time, timestamp within 5 minutes. A wrong, missing or stale signature is `401`, counted, and nothing is published. A valid webhook is turned into one normalised event and published to `psp.events.v1`; the answer is `200` only after Kafka acknowledged it, otherwise `503`, so the provider sends it again. The gateway keeps no state: a webhook delivered twice is published twice with the same `event_id`, and the core drops the copy.

The timestamp tolerance holds in both directions. A body over 64 KiB is `413`. A signed body that cannot be read as an event is `400`. An unknown provider in the path is `404`. The wait for Kafka is bounded by `PSPGW_PUBLISH_TIMEOUT` (default 5 s) and is not cancelled when the sender hangs up. A webhook that was answered `503` may still reach the topic later; the provider's redelivery is then a copy with the same `event_id`. So `503` means "not known to be published", not "not published".

Metrics: `pspgw_webhooks_total{provider,result}` with `result` in `published`, `bad_signature` (which includes a body too long or cut off, as it cannot be verified), `invalid` (signed by the provider and still not understood), `publish_failed` (a count of `503` answers); `pspgw_provider_requests_total{provider,call,outcome}` with `call` in `initiate`, `status` and `outcome` in `accepted`, `declined`, `not_found`, `pending`, `succeeded`, `failed`, `unavailable`, `unknown`; `pspgw_provider_request_duration_seconds{provider,call}`.

```
pspgw/
  cmd/pspgw/
  internal/provider/     the Provider interface, one package per provider (alpha, bravo),
                         and providertest: the tests every adapter must pass
  internal/adapters/     grpcapi, webhook (HTTP), kafkaout, metrics
  internal/auth/         bearer tokens
  internal/server/       wiring and Run, so tests can start the whole gateway
  gwtest/                starts a real gateway for the tests of other packages
```

| Variable | Default |
|---|---|
| `PSPGW_API_TOKENS` | required; comma-separated, each at least 16 characters |
| `PSPGW_ALPHA_WEBHOOK_SECRET`, `PSPGW_BRAVO_WEBHOOK_SECRET` | required; at least 16 characters |
| `PSPGW_HTTP_ADDR`, `PSPGW_GRPC_ADDR` | `:8081`, `:50051` |
| `PSPGW_ALPHA_URL`, `PSPGW_BRAVO_URL` | `http://localhost:8090/alpha`, `http://localhost:8090/bravo` |
| `PSPGW_KAFKA_BROKERS`, `PSPGW_KAFKA_TOPIC` | `localhost:9092`, `psp.events.v1` |
| `PSPGW_PROVIDER_TIMEOUT`, `PSPGW_PUBLISH_TIMEOUT` | `5s`, `5s` |
| `PSPGW_SHUTDOWN_TIMEOUT`, `PSPGW_DRAIN_DELAY` | `15s`, `0s` |
| `PSPGW_LOG_LEVEL` | `info` |

## `pspsim`: two fake providers

HTTP, port `8090`. It exists so the failure cases can be shown and tested. It keeps attempts in memory and sends webhooks to the gateway. Its API needs no authentication.

Webhooks go to `PSPSIM_WEBHOOK_URL` with the provider's name appended, signed with a per-provider secret, and are sent again with back-off until a `2xx` answer or `PSPSIM_WEBHOOK_ATTEMPTS` tries. The webhooks of one payment go out in the scenario's order. Event ids are random, so a restarted simulator never reuses one. The package `pspsim/sim` starts a simulator inside a test.

| | `alpha` | `bravo` |
|---|---|---|
| Start a payment | `POST /alpha/v1/charges` and `/alpha/v1/payouts`, JSON, amount in minor units | `POST /bravo/transactions`, JSON, amount as a decimal string, `type` `PAYIN` or `PAYOUT` |
| Idempotency | header `Idempotency-Key` | body field `merchantReference` |
| Status | `GET /alpha/v1/charges/{id}`; words `pending`, `succeeded`, `failed` | `GET /bravo/transactions?merchantReference=`; words `IN_PROGRESS`, `OK`, `KO` |
| Webhook signature | header `X-Alpha-Signature: t=<unix>,v1=<hex hmac of "t.body">` | headers `X-Bravo-Timestamp` and `X-Bravo-Signature` (base64 hmac of timestamp, a newline, body) |

A scenario is chosen by the prefix of the instrument token:

| Prefix | Behaviour |
|---|---|
| `tok_ok_` | accept, then webhook `succeeded` |
| `tok_decline_` | decline: the payment itself is refused for insufficient funds (not retryable elsewhere) |
| `tok_unsupported_` | `alpha` declines as not supported (retryable elsewhere); `bravo` accepts |
| `tok_down_` | `alpha` answers `503` and takes nothing; `bravo` accepts |
| `tok_hang_` | the provider takes the request, then holds its answer for `PSPSIM_HANG_DURATION` (default 30 s, longer than the gateway's limit); the payment succeeds at the provider, no webhook is sent, and only status shows it |
| `tok_dup_` | accept, then the same success webhook three times |
| `tok_order_` | accept, then `succeeded` before `pending` |
| `tok_late_fail_` | accept, `succeeded`, then `failed` with a processing error |
| `tok_silent_` | accept, succeed, send no webhook; status shows the success |
| `tok_stuck_` | accept, stay pending for ever, send no webhook |
| `tok_amount_` | accept, then `succeeded` with one minor unit more |
| anything else | declined as an invalid instrument (not retryable elsewhere) |

## Events

JSON, UTF-8. Schemas and examples in `api/events/`; the tests of both services read the same example files. Consumers ignore fields they do not know. A breaking change means a new topic.

| Topic | Key | Producer | Schema |
|---|---|---|---|
| `psp.events.v1` | `payment_id` | `pspgw` | `provider-event.v1.schema.json` |
| `payments.events.v1` | `payment_id` | `payd`, through the outbox | `payment-event.v1.schema.json` |
| `psp.events.v1.dlt` | as received | `payd` | the record as it was, plus `dlt-reason`, `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset` |

`event_id` of a provider event is the provider's name, a colon, and the provider's own event id, so a redelivery has the same id. `sequence` of a payment event rises by one per payment, starting at 1.

Nobody creates topics at run time. The Compose stack creates all three with an init job.

## What can go wrong, and what then happens

| Area | Case | What happens |
|---|---|---|
| Idempotency | The client repeats `POST /v1/payments` | The stored payment is returned. The key is unique in the database; the loser of a race reads the winner's row. |
| Idempotency | `payd` repeats `Initiate` after a crash | The provider sees the same `attempt_id` and answers as before. |
| Idempotency | A provider event is delivered again | Its `event_id` is already in `inbox`; the transaction does nothing. |
| Idempotency | A ledger transfer is asked for twice | The unique key on (`payment_id`, `kind`) refuses the second. |
| Retries | `Initiate` fails with `UNAVAILABLE` and the gateway's mark | Retried with back-off and jitter, a bounded number of times, then fallback. |
| Retries | A record cannot be processed because PostgreSQL is down | The consumer retries without end and commits no offset. An invalid record goes to the dead-letter topic at once. |
| Retries | The provider retries a webhook because the gateway answered `503` | A second event with the same id; see idempotency. |
| Retries | Kafka is unreachable while a webhook arrives | `503`; the provider sends it again. The first try may still reach the topic later, as a copy with the same `event_id`. |
| Partial failure | `payd` dies after the provider accepted and before it stored the answer | The attempt is still `INITIATING`. The runner calls `Initiate` again with the same id. No second attempt is created. |
| Partial failure | `payd` dies after the provider accepted, and the repeated `Initiate` is answered `UNAVAILABLE` until the tries are used up | The attempt becomes `UNKNOWN`, not `FAILED`. The status is asked before anything else. |
| Partial failure | The gateway dies after it began its answer to `Initiate` | The client gets `UNAVAILABLE` from the gRPC library, without the gateway's mark. That is an unknown outcome: the attempt becomes `UNKNOWN` and the status is asked before anything else. |
| Partial failure | `Initiate` timed out, the first status question finds nothing, and the provider takes the request a moment later | The `NOT_FOUND` is not believed before the attempt has been `UNKNOWN` for `PAYD_NOT_FOUND_AFTER`. The question is asked again and finds the attempt; no second provider was tried in between. |
| Partial failure | PostgreSQL drops its connections in the middle of a step, or cancels a statement | The call fails as unavailable; nothing is half written; the repeat finishes the step. |
| Partial failure | `payd` dies after commit and before the publish | The outbox row is still pending; a relay sends it. |
| Partial failure | The publish succeeded but marking the row sent failed | The event is published twice. Consumers drop the copy by `event_id`. |
| Partial failure | The gateway published the event but its `200` never reached the provider | The provider sends again; the core drops the copy. |
| Ordering | Events of one payment arrive in the wrong order | The state machine accepts only moves forward. `PENDING` after `SUCCEEDED` is ignored. |
| Ordering | `FAILED` arrives after `SUCCEEDED`, or the amount differs | Nothing is reversed. The payment goes to `NEEDS_REVIEW` (amount) or the event is recorded as a contradiction (late failure), and a counter rises. |
| Ordering | A success arrives after the deadline moved the payment to `NEEDS_REVIEW` | It stays `NEEDS_REVIEW`; the event is stored on it. A person decides. |
| Concurrency | Two withdrawals of one account at once | The conditional update lets only as many through as the balance covers. |
| Concurrency | A provider event and the sweeper act on one payment at once | Both take the payment's row lock; the second sees the new state and does nothing. |
| Concurrency | A provider event is consumed while the answer to `Initiate` is still on its way | The event is applied. The late answer does not move the attempt back. |
| Concurrency | A worker's claim runs out during a call and another worker repeats the step | The first worker's result is dropped. The provider saw the same attempt id twice and answered the same. |
| Concurrency | A worker stands still for longer than its claim and wakes up before its call | It checks its own clock before each call, finds less than a call's time left of the claim, and calls nothing. Without the check it would call a provider the payment may have left. |
| Concurrency | Two `payd` instances | Claims with `SKIP LOCKED` and `claimed_until` for the saga and for the outbox. |
| Concurrency | The consumer group rebalances in the middle of a record | The record is processed again by the new owner; see idempotency. |
| Shutdown | `SIGTERM` during a provider call | The call finishes or times out and its answer is stored; no further call is started for that payment; the claim is released; no goroutine is left running. |

## Local topology

Host ports are chosen so that this stack can run next to `fincrime-stack`.

| Service | Container port | Host port |
|---|---|---|
| payd HTTP | 8080 | 8180 |
| pspgw HTTP / gRPC | 8081 / 50051 | 8181 / 50151 |
| pspsim HTTP | 8090 | 8190 |
| Kafka | 9092 | 9192 |
| PostgreSQL | 5432 | 5532 |
| Prometheus | 9090 | 9190 |
| Grafana | 3000 | 3100 |

Every host port is bound to `127.0.0.1`. The values in `.env.example` are demo values and say so; they are also the defaults in `compose.yaml`, so the stack starts without a `.env` file.

Each of the three topics (`psp.events.v1`, its dead-letter topic and `payments.events.v1`) has three partitions on the one broker. That is enough to show the keying: the records of one payment are always in one partition and so in order.

The stack shortens five timings so that the slow scenarios of the demo finish in about half a minute: status is asked after 3 s instead of 30 s, the payment deadline is 30 s instead of 15 min, a `NOT_FOUND` for an unknown attempt is believed after 8 s instead of 30 s, the gateway's time limit for a provider call is 2 s instead of 5 s, and the fake provider's "hang" lasts 4 s instead of 30 s. A deployment would start from the defaults.

## Operations

`make up` builds the three images and starts the stack; it returns when every service is healthy. `make demo` runs `scripts/demo.sh`, which is also the end-to-end test in CI: fifteen scenarios through the public API, then a check that the ledger sums to zero and a check of the payment events on Kafka. It exits non-zero on a wrong result and can be run again against the same stack.

Prometheus scrapes `payd` and `pspgw` every five seconds and evaluates eight alert rules in `deploy/prometheus/alerts.yml`. Each rule has a test in `alerts_test.yml` and a page in [`docs/runbooks/`](runbooks/README.md).

| Alert | Fires when |
|---|---|
| `LedgerImbalance` | the balances of a currency do not sum to zero |
| `ServiceDown` | `payd` or `pspgw` could not be scraped for one minute |
| `ConsumerRetrying` | `payd` keeps failing on a provider event for two minutes |
| `PaymentsNeedReview` | at least one payment is in `NEEDS_REVIEW` |
| `OutboxStalled` | the oldest unsent outbox row is older than a minute, for two minutes |
| `ProviderFailing` | more than a fifth of at least twenty calls to a provider ended unavailable or unknown, for five minutes |
| `WebhookSignatureFailures` | a webhook with a bad signature arrived in the last ten minutes |
| `ProviderEventsDeadLettered` | a provider event was sent to the dead-letter topic in the last ten minutes |

There is no Alertmanager in the stack: the alerts are visible in Prometheus, and nothing sends them anywhere. The demo leaves two payments in `NEEDS_REVIEW` on purpose, so `PaymentsNeedReview` fires after it.

Things to know when reading the numbers:

- `payd_payments_total` counts a payment once for every state it enters, not once per payment. The number of payments is the series with `state="CREATED"`.
- The gauges (`payd_outbox_pending`, `payd_outbox_oldest_age_seconds`, `payd_payments_needs_review`, `payd_ledger_imbalance_minor`) are measured every five seconds, so they are up to five seconds behind.
- The container health checks ask `/healthz`, which says only that the process answers. `/readyz` is what a load balancer should ask; the Kubernetes manifests use it for readiness.

`deploy/k8s/` holds a kustomize base for the two services. It is checked against the API schemas in CI and has not been run on a cluster.

## Not in the first version

A real risk check behind the `RiskChecker` port, reconciliation against a provider's settlement file, refunds, chargebacks, partial amounts, fees, currency conversion, real providers and card data, routing by measured success rate, tracing, a back-office screen for payments in `NEEDS_REVIEW`, an Alertmanager with a route to a person, TLS between the services, more than one broker or database node, and running the Kubernetes manifests on a cluster.
