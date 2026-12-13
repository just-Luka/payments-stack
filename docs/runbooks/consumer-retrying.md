# ConsumerRetrying

Severity: critical.

## What it means

`payd` read a record from `psp.events.v1` that it understands and could not process, and this has gone on for two minutes. The usual cause is PostgreSQL being away or refusing writes.

`payd` does not give up on such a record and does not skip it: it tries again without end and commits no offset. So nothing is lost. But nothing behind that record on the same partition is processed either. Provider events are not applied meanwhile. Payments still finish through status queries, later, and those that do not go to `NEEDS_REVIEW` at their deadline.

A record that is itself unusable never causes this alert. It goes to the dead-letter topic at once.

## How to check

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=increase(payd_consume_failures_total[5m])' | jq '.data.result'
docker compose logs --tail=100 payd | grep -i -E 'consum|event|postgres|error'
curl -s -o /dev/null -w 'payd readyz %{http_code}\n' http://localhost:8180/readyz
docker compose ps postgres kafka
```

How far behind the consumer group is. `LAG` grows while the alert is on:

```
kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group payd
```

Whether the database takes writes:

```
psql -c "SELECT pg_is_in_recovery(), now()"
```

## What to do

1. Remove the cause: bring PostgreSQL back, free its disk, end the lock that blocks it. The log line of `payd` names the error.
2. Do nothing else. The consumer goes on by itself with the record it was holding, and the lag falls.
3. When the lag is back at zero, look at `payd_payments_needs_review`: payments whose deadline passed during the outage are there now.

## What not to do

- Do not move the consumer group's offsets past the record. It is a provider's word about a payment; skipped, the payment waits for a status query or ends in review.
- Do not delete and recreate the topic, and do not change its number of partitions: the order of one payment's events depends on it.
- Do not restart `payd` again and again. It was not the cause, and each start begins the same record anew.
