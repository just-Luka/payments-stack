# WebhookSignatureFailures

Severity: warning.

## What it means

`pspgw` answered `401` to one or more webhooks in the last ten minutes: the signature was wrong or missing, or its timestamp was more than five minutes away from the gateway's clock. Nothing was published for them.

There are three possible causes, and they call for different things: the secret differs between the provider and the gateway (often after a rotation on one side only), a clock is off, or someone who is not the provider is calling the address.

Payments still finish: `payd` asks the provider for the status of an attempt it has heard nothing about. They finish later, after `PAYD_STATUS_AFTER`.

## How to check

How many, for which provider, and whether any webhook of that provider still gets through:

```
curl -s http://localhost:9190/api/v1/query --data-urlencode 'query=sum by (provider, result) (increase(pspgw_webhooks_total[10m]))' | jq -r '.data.result[] | "\(.metric.provider) \(.metric.result) \(.value[1])"'
```

- All webhooks of one provider fail and none is published: the secret or a clock.
- A few fail beside many that pass: someone else is calling, or the provider repeats very old deliveries.

The gateway logs each refusal with its reason at level `debug`. Turn that on for a while, then read the log; the last line sets the level back:

```
PSPGW_LOG_LEVEL=debug docker compose up -d pspgw
docker compose logs --tail=200 pspgw | grep 'webhook refused'
docker compose up -d pspgw
```

The gateway starts again each time, which takes a few seconds; providers send again what was refused meanwhile.

The clocks. The gateway's log lines carry its time in UTC; compare with a clock you trust:

```
docker compose logs --tail=1 pspgw
date -u
```

Whether both sides of this stack were given the same secrets, without printing them. Both lines must say `true`:

```
docker compose config --format json | jq '.services | .pspsim.environment.PSPSIM_ALPHA_WEBHOOK_SECRET == .pspgw.environment.PSPGW_ALPHA_WEBHOOK_SECRET'
docker compose config --format json | jq '.services | .pspsim.environment.PSPSIM_BRAVO_WEBHOOK_SECRET == .pspgw.environment.PSPGW_BRAVO_WEBHOOK_SECRET'
```

## What to do

- **A secret differs**: set the same value on both sides and restart the side that changed. The provider sends its failed webhooks again; nothing else is needed.
- **A clock is off**: fix the clock.
- **Someone else is calling**: the gateway did its job. Find out where the calls come from at the edge (load balancer, firewall) and close that way in. Treat the webhook secret as possibly known only if signatures were valid; here they were not.

## What not to do

- Do not switch the signature check off, and do not widen the five minutes. The check is the only thing that makes a webhook the provider's word.
- Do not log webhook bodies or secrets to find the fault.
- Do not replay refused webhooks by hand with a signature you made yourself.
