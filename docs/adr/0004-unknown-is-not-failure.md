# 4. Unknown is not failure

Status: accepted

## Context

When a call to a provider times out, the caller does not know what happened. The request may never have arrived. It may have arrived and been refused. It may have arrived and moved the money, with only the answer lost.

Treating a timeout as a failure is the usual first version, and it is how money moves twice: the payment is sent to a second provider while the first one is completing it. For a withdrawal the same mistake releases held funds that have already left.

## Decision

Only a provider's own answer makes an attempt fail.

- The gateway tells the two cases apart and the difference is part of its contract. `UNAVAILABLE` means the provider did not take the request: the connection was refused, or the provider answered that it is not accepting requests. `DEADLINE_EXCEEDED`, and any error the gateway cannot classify, means the request may have been taken.
- The gateway is not the only one that can produce `UNAVAILABLE`. The gRPC library reports a connection that broke after the request was sent with the same code, and so can a proxy, also when the gateway had already passed the request on. So the gateway marks its own `UNAVAILABLE` with a trailer (`x-pspgw-status: not-taken`), and the core reads `UNAVAILABLE` as "not taken" only with that mark, or when the call was never sent because there was no connection to the gateway. Every other `UNAVAILABLE` is unknown.
- After `UNAVAILABLE` the core retries, and then falls back to the next provider.
- One case makes `UNAVAILABLE` unsafe: an earlier call for the same attempt was sent and its answer was never stored, because the process died or lost its claim. The provider may have taken that first call. The attempt row counts the calls sent, and when the count says an answer is missing, running out of retries makes the attempt `UNKNOWN`, not `FAILED`.
- After anything else the attempt becomes `UNKNOWN`. The core asks for its status until the provider says succeeded, failed or never heard of it. Only the provider's own word, "failed" or "never heard of it", allows fallback.
- "Never heard of it" is believed only when the attempt has been `UNKNOWN` for a minimum time (`PAYD_NOT_FOUND_AFTER`, 30 s by default, longer than the gateway's time limit for a provider call). A request can still be in a queue or on its way when the first question is answered. Before that time the answer is recorded and the question is asked again.
- A payment has at most one live attempt. A partial unique index in the database enforces this, so a bug in the Go code cannot start a second one.
- If nothing is known by the payment's deadline, the payment becomes `NEEDS_REVIEW`. Held funds stay held. A person decides.

## Consequences

- A payment cannot be sent to two providers because of a timeout.
- A gateway and a core have to agree on the mark. A gateway without it is read as "unknown" every time, which is slow and safe, so the gateway is updated first.
- Some payments end in `NEEDS_REVIEW` that a looser rule would have failed and retried. That is the intended trade: a client who waits, against a client who is paid twice or charged twice.
- `NEEDS_REVIEW` needs someone to look at it. This version has a gauge and an alert for it and no screen to resolve it.
- The rule depends on the provider's status query being truthful, in particular on "not found" meaning not taken. The minimum time covers the common exception: a request that is still queued or on its way when the first question is asked. It is a judgement, not a proof. A provider that answers "not found" for longer than that and then takes the request would break the rule. With such a provider the minimum time has to be at least the payment deadline, which reads "not found" as unknown, and fallback after a timeout is then not possible at all.
- Deciding what counts as "did not take the request" is the gateway's job for each provider, and a wrong guess there is the most dangerous bug this system can have. When in doubt the gateway says unknown.

## Alternatives considered

- **Timeout means failed, then fall back.** Fewer stuck payments, and double payments.
- **Timeout means retry the same provider with the same idempotency key until it answers.** Safe where the provider honours the key, and used here for the crash case. On its own it never falls back, and it blocks on a provider that is down.
- **Cancel at the first provider, then fall back.** Correct where a provider offers a reliable cancel. Many do not, and a cancel can time out too.
