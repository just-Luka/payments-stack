# ServiceDown

Severity: critical.

## What it means

Prometheus has not been able to scrape `payd` or `pspgw` for one minute. The process is gone, hangs, or cannot be reached.

- Without **`payd`** no payment is accepted. Payments that are not final wait in the database, and provider events wait in Kafka. Nothing is lost, but deadlines keep running: a payment that passes its deadline while `payd` is away goes to `NEEDS_REVIEW` when it comes back.
- Without **`pspgw`** no provider is called. `payd` reads a gateway it cannot reach as "the provider did not take the request": it tries four times in about three and a half seconds, gives that attempt up and goes on to the next provider of the route, which fails the same way. A payment whose route is used up is `FAILED` with `provider_unavailable`, and the hold of a withdrawal is released. So a gateway outage of more than a few seconds fails the payments that are started during it. No money moves, and the client can try again with a new `Idempotency-Key`. Attempts the providers had already accepted are not touched: they finish when the gateway is back. Webhooks are refused at the door; providers send them again later.

## How to check

```
docker compose ps payd pspgw
docker compose logs --tail=50 payd
docker compose logs --tail=50 pspgw
curl -s -o /dev/null -w 'payd  healthz %{http_code}\n' http://localhost:8180/healthz
curl -s -o /dev/null -w 'payd  readyz  %{http_code}\n' http://localhost:8180/readyz
curl -s -o /dev/null -w 'pspgw healthz %{http_code}\n' http://localhost:8181/healthz
curl -s -o /dev/null -w 'pspgw readyz  %{http_code}\n' http://localhost:8181/readyz
```

`http://localhost:9190/targets` shows what Prometheus sees and the error of its last scrape.

A service that exits at once with code 2 has a configuration problem; its first lines name the variable. A container that was killed for memory shows `OOMKilled`:

```
docker inspect -f '{{.State.ExitCode}} {{.State.OOMKilled}}' "$(docker compose ps -aq payd)"
```

`/healthz` answering and `/readyz` not means the process is fine and a dependency is away: PostgreSQL, Kafka or the gateway for `payd`; Kafka or the topic for `pspgw`. Then the dependency is the problem, not the service.

## What to do

1. Read the log before starting anything.
2. Start the service again: `docker compose up -d payd` or `docker compose up -d pspgw`. Both are safe to start at any time. `payd` picks up every payment where it was left; a call to a provider that was cut off is repeated with the same attempt id, and the provider answers as before.
3. Afterwards look at what the outage left behind: `payd_payments_needs_review`, the payments that failed while the gateway was away (the first query), and attempts without an outcome (the second):

```
psql -c "SELECT date_trunc('minute', updated_at) AS minute, count(*) FROM payments.payment WHERE state = 'FAILED' AND failure_code = 'provider_unavailable' GROUP BY 1 ORDER BY 1 DESC LIMIT 10"
psql -c "SELECT provider, state, count(*) FROM payments.attempt WHERE state IN ('INITIATING', 'UNKNOWN') GROUP BY provider, state"
```

## What not to do

- Do not run `docker compose down -v` to "get it clean". `-v` deletes the database, and with it the ledger.
- Do not start a second copy by hand with other settings while the first may still run against the same database with a different routing table.
- Do not restart in a loop when `/healthz` answers. A restart does not bring a dependency back.
