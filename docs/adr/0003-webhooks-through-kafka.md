# 3. Provider webhooks reach the core through Kafka

Status: accepted

## Context

Providers report results by calling a webhook. They call when they like, more than once, sometimes in the wrong order, and they retry only for a limited time. If the receiver is down or slow for longer than that, the result is lost and has to be fetched by asking for the status.

The receiver also has to speak each provider's protocol: its signature scheme, its field names, its status words.

## Decision

Webhooks are received by the gateway (`pspgw`), not by the core. The gateway checks the signature and its timestamp, turns the body into one normalised event, and publishes it to the topic `psp.events.v1` with the payment id as key. It answers `200` only after Kafka acknowledged the record, and `503` otherwise, so that the provider sends again.

The gateway keeps no state. It does not remove duplicates. The core consumes the topic and drops an event it has already seen by its `event_id`, which is built from the provider's own event id so that a redelivery has the same one.

## Consequences

- The core can be down, slow or deploying without a webhook being lost. The webhook endpoint depends on Kafka only.
- Provider protocol code stays in one service. The core sees one event shape.
- Events of one payment are in one partition, so the core processes them one at a time. They can still arrive out of order, because the provider can send them out of order; the state machine handles that.
- A result reaches the core later than a direct call would bring it: one publish and one consume more. For payments, which take seconds at the provider, this is not noticed.
- If Kafka is down, webhooks are refused and the provider's retries are the buffer. If those run out, the sweeper's status query finds the result. A lost webhook is therefore a delay, not a lost payment. This is tested.
- Events are published at least once. Every guarantee about duplicates rests on the core's inbox table.

## Alternatives considered

- **The gateway calls the core directly.** One hop fewer. But then the core must be up for a webhook to be accepted, a slow database makes webhooks time out, and the provider's retry policy decides what is lost.
- **The core receives webhooks itself.** No gateway service at all. The core would then hold every provider's protocol code and secrets, and would change whenever a provider does.
- **The gateway stores webhooks in its own database first.** Survives a Kafka outage, at the price of a second store, a second outbox and a second place where a payment's story lives.
