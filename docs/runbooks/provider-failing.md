# ProviderFailing

Severity: warning.

## What it means

For five minutes, more than a fifth of the `Initiate` calls to one provider ended without an answer the gateway could use. The two outcomes behind it are very different:

- **`unavailable`**: the provider did not take the request (no connection, or it answered `503` with its own error body). `payd` tries again a few times, then gives that attempt up and tries the next provider of the route. Safe.
- **`unknown`**: the request may have reached the provider (a timeout, a broken answer). `payd` does **not** try another provider. It asks this provider for the status until it answers or the payment's deadline passes.

## How to check

Which of the two it is:

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=sum by (provider, outcome) (increase(pspgw_provider_requests_total{call="initiate"}[5m]))' | jq -r '.data.result[] | "\(.metric.provider) \(.metric.outcome) \(.value[1])"'
```

How long the calls take; a p95 at the time limit (`PSPGW_PROVIDER_TIMEOUT`) means the provider is slow, not down:

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=histogram_quantile(0.95, sum by (le, provider) (rate(pspgw_provider_request_duration_seconds_bucket{call="initiate"}[5m])))' | jq '.data.result'
```

Whether status queries are answered, which is what payments with an unknown outcome wait for:

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=sum by (provider, outcome) (increase(pspgw_provider_requests_total{call="status"}[5m]))' | jq -r '.data.result[] | "\(.metric.provider) \(.metric.outcome) \(.value[1])"'
```

The gateway's own words, one line per failed call with the attempt id:

```
docker compose logs --tail=200 pspgw | grep 'provider call failed'
```

What is waiting for this provider:

```
psql -c "SELECT provider, state, count(*), min(created_at) AS oldest FROM payments.attempt WHERE state IN ('INITIATING', 'ACCEPTED', 'UNKNOWN') GROUP BY provider, state ORDER BY provider, state"
```

## What to do

- Tell the provider, with times and a few attempt ids.
- **Mostly `unavailable`**: routes with a second provider already fall back. Routes with this provider alone fail their payments with `provider_unavailable`; clients can try again later. If the outage lasts, take the provider out of `payd/routing/routes.json` or move it down, and release that change like any other.
- **Mostly `unknown`**: watch the status queries. When the provider answers them, the waiting payments finish by themselves. Those it never answers go to `NEEDS_REVIEW` at their deadline; see [payments-need-review.md](payments-need-review.md).

## What not to do

- Do not mark attempts with an unknown outcome as failed to make `payd` try the next provider. If the first provider did take the payment, the client is charged or paid twice.
- Do not raise `PSPGW_PROVIDER_TIMEOUT` far up to make timeouts go away. Calls then hold workers for longer, and the time limit of `payd` for a call (`PAYD_CALL_TIMEOUT`) must stay above it.
- Do not restart the gateway. It keeps no state, and the provider is not better for it.
