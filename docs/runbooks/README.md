# Runbooks

One page per alert in `deploy/prometheus/alerts.yml`. Each says what the alert means, how to check, what to do and what not to do.

| Alert | Severity | Page |
|---|---|---|
| `LedgerImbalance` | page | [ledger-imbalance.md](ledger-imbalance.md) |
| `ServiceDown` | critical | [service-down.md](service-down.md) |
| `ConsumerRetrying` | critical | [consumer-retrying.md](consumer-retrying.md) |
| `PaymentsNeedReview` | warning | [payments-need-review.md](payments-need-review.md) |
| `OutboxStalled` | warning | [outbox-stalled.md](outbox-stalled.md) |
| `ProviderFailing` | warning | [provider-failing.md](provider-failing.md) |
| `WebhookSignatureFailures` | warning | [webhook-signature-failures.md](webhook-signature-failures.md) |
| `ProviderEventsDeadLettered` | warning | [provider-events-dead-lettered.md](provider-events-dead-lettered.md) |

The commands are written for the Compose stack of this repository and are run from its root. They use the demo values; set the variables first if yours differ:

```
export PAYD_API_TOKEN=demo-payd-token-not-a-secret
psql() { docker compose exec -T postgres psql -U payd -d payd "$@"; }
kafka() { docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx96m kafka "$@"; }
```

A PromQL query can be pasted into Prometheus at `http://localhost:9190`, or asked from the shell:

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=payd_payments_needs_review' | jq '.data.result'
```

Two rules hold on every page:

- **The database is the record.** Nobody changes a payment, an attempt, a balance or a transfer with SQL by hand. The queries here only read.
- **Unknown is not failure.** A payment without an answer is not a failed payment. Treating it as one is how money is paid twice.
