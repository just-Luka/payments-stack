# ProviderEventsDeadLettered

Severity: warning.

## What it means

`payd` read records from `psp.events.v1` that it can never process and moved them, as they were, to `psp.events.v1.dlt`. Such a record is not valid JSON, does not fit the event schema, or speaks of a payment that does not exist.

The gateway writes only events it built itself from a signed webhook, so a record like this should not exist. When one does, either something else wrote to the topic, the gateway and `payd` disagree about the schema (a release of one without the other), or a provider sent a webhook about a payment of another system.

Each such record is a provider's word about money that was set aside unread.

## How to check

The records, with the reason and where each came from:

```
kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic psp.events.v1.dlt --from-beginning --timeout-ms 5000 --formatter-property print.headers=true --formatter-property print.key=true
```

The headers are `dlt-reason`, `dlt-original-topic`, `dlt-original-partition` and `dlt-original-offset`. The key is the `payment_id` the record claimed.

Whether that payment exists, and what it knows of its provider:

```
curl -s -H "Authorization: Bearer $PAYD_API_TOKEN" http://localhost:8180/v1/payments/<payment id> | jq '{state, attempts, history}'
```

Whether the gateway refused or let through anything unusual at that time:

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=sum by (provider, result) (increase(pspgw_webhooks_total[30m]))' | jq -r '.data.result[] | "\(.metric.provider) \(.metric.result) \(.value[1])"'
```

## What to do

1. Read every record and its reason. Decide for each which of the three causes it is.
2. **Schema disagreement**: fix the release. Then put the records back on `psp.events.v1` unchanged, with their keys. `payd` applies each once; a record it had already applied is dropped by its `event_id`.
3. **A payment that does not exist here**: find out whose it is. If a provider sends webhooks of another merchant or another environment to this address, tell the provider.
4. **Something else writes to the topic**: find it and stop it. Only the gateway may produce there.

## What not to do

- Do not empty the dead-letter topic. It is the only copy of those records.
- Do not put records back before the cause is fixed. They come straight back.
- Do not edit a record to make it pass. Changed, it is no longer the provider's word.
