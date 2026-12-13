# pspsim

**A test tool, not a product.** `pspsim` plays two payment providers, `alpha` and `bravo`, so that the failure cases of the payments stack can be shown and tested. It moves no money, checks no caller, keeps everything in memory and forgets it on restart. Do not put it where real payments can reach it.

The two providers differ on purpose: paths, request shapes, amount formats, status words, idempotency mechanisms and webhook signatures. That is what the gateway (`pspgw`) has to translate. The full contract is in [`docs/architecture.md`](../docs/architecture.md).

## The two providers

| | `alpha` | `bravo` |
|---|---|---|
| Start | `POST /alpha/v1/charges` (deposit), `POST /alpha/v1/payouts` (withdrawal) | `POST /bravo/transactions` with `type` `PAYIN` or `PAYOUT` |
| Amount | `amount`: integer of minor units | `amount`: decimal string with two decimals, `"250.00"` |
| Currency | lower case, `"eur"` | upper case, `"EUR"` |
| Method | `card`, `bank_transfer`, `ewallet` | `CARD`, `BANK`, `WALLET` |
| Idempotency key | header `Idempotency-Key` | body field `merchantReference` |
| The caller's payment id | `metadata.payment_id` | `orderId` |
| Accepted | `201`, `status` `pending` | `200`, `status` `IN_PROGRESS` |
| Declined | `402` with `error.code` | `200`, `status` `KO` with `reasonCode` |
| Status | `GET /alpha/v1/charges/{id}`; `{id}` is alpha's id or the idempotency key; unknown is `404` with `error.code` `resource_missing` | `GET /bravo/transactions?merchantReference=`; unknown is `200` with an empty list |
| Status words | `pending`, `succeeded`, `failed` | `IN_PROGRESS`, `OK`, `KO` |
| Failure codes | `insufficient_funds`, `payment_method_unsupported`, `invalid_source`, `processing_error` | `51`, `57`, `14`, `96` |
| Webhook signature | `X-Alpha-Signature: t=<unix>,v1=<hex HMAC-SHA-256 of "t.body">` | `X-Bravo-Timestamp: <unix>` and `X-Bravo-Signature: <base64 HMAC-SHA-256 of timestamp, newline, body>` |

Example start requests:

```
POST /alpha/v1/charges
Idempotency-Key: 5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01

{"amount":25000,"currency":"eur","method":"card","source":"tok_ok_4f18",
 "metadata":{"payment_id":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11","attempt_id":"5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01"}}
```

```
POST /bravo/transactions

{"merchantReference":"5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01","orderId":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11",
 "type":"PAYIN","amount":"250.00","currency":"EUR","paymentMethod":"CARD","instrumentToken":"tok_ok_4f18"}
```

The same idempotency key with the same data returns the first answer and starts nothing new. The same key with other data is `409`.

## Scenarios

The prefix of the instrument token selects what happens. The rest of the token is free.

| Prefix | Behaviour |
|---|---|
| `tok_ok_` | accept, then webhook `succeeded` |
| `tok_decline_` | decline as insufficient funds |
| `tok_unsupported_` | `alpha` declines as not supported; `bravo` accepts and succeeds |
| `tok_down_` | `alpha` answers `503` and stores nothing; `bravo` accepts and succeeds |
| `tok_hang_` | take the payment, mark it succeeded, hold the answer back for `PSPSIM_HANG_DURATION`; no webhook |
| `tok_dup_` | accept, then the same success webhook three times (one event id) |
| `tok_order_` | accept, then `succeeded` before `pending` |
| `tok_late_fail_` | accept, `succeeded`, then `failed` |
| `tok_silent_` | accept, succeed, send no webhook |
| `tok_stuck_` | accept, stay pending for ever, send no webhook |
| `tok_amount_` | accept, then `succeeded` with one minor unit more than was asked for |
| anything else | decline as an invalid instrument, so that a misspelt prefix cannot pass for a success |

## Webhooks

A webhook of `alpha` goes to `PSPSIM_WEBHOOK_URL` + `/alpha`, one of `bravo` to `PSPSIM_WEBHOOK_URL` + `/bravo`. Every answer that is not `2xx` counts as a failure: the webhook is sent again with a pause that doubles up to a maximum, at most `PSPSIM_WEBHOOK_ATTEMPTS` times, then it is dropped. The body and the event id stay the same on every try; the signature is made anew, because its timestamp is the time of sending. Webhooks of one payment are sent one after the other, so a later one waits for an earlier one.

Event ids are random, not counted. A restarted simulator never reuses one.

## Run it

```
PSPSIM_ALPHA_WEBHOOK_SECRET=alpha-secret-0123456789 \
PSPSIM_BRAVO_WEBHOOK_SECRET=bravo-secret-0123456789 \
go run ./pspsim/cmd/pspsim
```

| Variable | Default | Meaning |
|---|---|---|
| `PSPSIM_ALPHA_WEBHOOK_SECRET` | none, required | signs alpha's webhooks; at least 16 characters |
| `PSPSIM_BRAVO_WEBHOOK_SECRET` | none, required | signs bravo's webhooks; at least 16 characters |
| `PSPSIM_ADDR` | `:8090` | listen address |
| `PSPSIM_WEBHOOK_URL` | `http://localhost:8081/webhooks` | where webhooks go, without the provider's name |
| `PSPSIM_STEP_DELAY` | `200ms` | pause before each step after a payment was accepted |
| `PSPSIM_HANG_DURATION` | `30s` | how long a `tok_hang_` answer is held back; must be longer than the gateway's time limit |
| `PSPSIM_WEBHOOK_ATTEMPTS` | `10` | tries per webhook |
| `PSPSIM_WEBHOOK_BACKOFF` | `200ms` | pause after the first failed try |
| `PSPSIM_WEBHOOK_BACKOFF_MAX` | `5s` | longest pause between tries |
| `PSPSIM_WEBHOOK_TIMEOUT` | `5s` | time limit of one try |
| `PSPSIM_SHUTDOWN_TIMEOUT` | `5s` | time for open requests to finish after a stop signal |
| `PSPSIM_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

`GET /healthz` answers `200`. `pspsim -healthcheck` asks the running simulator for it and exits with 0 or 1; the container image has no shell, so its health check uses this.

The image is built from the repository root: `docker build -f pspsim/Dockerfile -t pspsim:dev .`

## Use it in a test

The package `pspsim/sim` runs the same simulator inside a test process:

```go
s, err := sim.Start(sim.Config{AlphaSecret: alphaSecret, BravoSecret: bravoSecret})
if err != nil {
	t.Fatal(err)
}
defer s.Close()

// s.AlphaURL() and s.BravoURL() are what the gateway is configured with.
s.SetWebhookURL(gatewayURL + "/webhooks") // once the gateway's address is known

// ... start a payment with a token such as sim.TokenDup + "1" ...

err = s.WaitIdle(ctx)       // every webhook was acknowledged or given up
tries := s.Deliveries()     // each try: provider, event id, try number, HTTP status, body, headers
held, ok := s.Lookup(sim.Bravo, attemptID) // the payment as the provider holds it
```

The defaults of the package are short (a step takes 10 ms, a hang 2 s), so tests are fast. The binary's defaults above are slower, so a person can watch.
