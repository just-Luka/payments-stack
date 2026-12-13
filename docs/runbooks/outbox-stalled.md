# OutboxStalled

Severity: warning.

## What it means

The oldest payment event that `payd` has stored and not yet published to `payments.events.v1` is more than a minute old, and has been for two minutes. The relay cannot reach Kafka, the topic is missing, or no relay runs.

Payments are not affected: their state, the ledger and the outbox row were written in one transaction, and the saga does not wait for the relay. Whoever reads `payments.events.v1` sees old states until the relay catches up.

While PostgreSQL is away the gauge keeps its last value. Then this alert says nothing and `ServiceDown` or `ConsumerRetrying` is the one to read.

## How to check

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=payd_outbox_pending' | jq '.data.result'
psql -c "SELECT count(*) AS waiting, min(created_at) AS oldest, count(claimed_until) AS claimed FROM payments.outbox WHERE sent_at IS NULL"
docker compose logs --tail=100 payd | grep -i -E 'outbox|relay|kafka|error'
docker compose ps kafka
```

Whether the topic exists and has a leader:

```
kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic payments.events.v1
```

## What to do

1. Bring Kafka back, or create the missing topic with the stack's own job: `docker compose up kafka-init`.
2. Do nothing else. The relay goes on by itself and publishes the waiting rows, oldest first for each payment.
3. Expect copies. A row that was published just before the outage and not yet marked may be published again. Consumers drop a copy by its `event_id`.

## What not to do

- Do not mark rows as sent by hand. An event that was never published is then lost for good, and readers never learn of that state change.
- Do not delete outbox rows to "clear the backlog".
- Do not publish the payloads to the topic by hand. The relay will publish them again, and one payment's events could then arrive out of order.
