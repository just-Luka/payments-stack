# PaymentsNeedReview

Severity: warning. `scripts/demo.sh` leaves two such payments behind on purpose with every run.

## What it means

One or more payments are in `NEEDS_REVIEW`. For the system that state is final: it will never move such a payment again. For a person it is open. A payment gets there in three ways:

- The provider confirmed **another amount or currency** than the payment has. Nothing was settled.
- The payment was **still not final at its deadline** (`PAYD_PAYMENT_DEADLINE`). The provider accepted it, or may have, and never said how it ended.
- A provider reported a **success for an attempt that is not the payment's live attempt**, for example under another provider's name.

In each case the system does not know whether money moved at the provider. For a withdrawal the funds were taken out of `available` when it was accepted and are still in `held`: the client cannot use them, and they have not been paid out in the ledger.

## How to check

Which payments:

```
psql -c "SELECT id, account_id, direction, amount_minor, currency, created_at, updated_at FROM payments.payment WHERE state = 'NEEDS_REVIEW' ORDER BY updated_at"
```

Why, for one of them. The history line of type `payment.needs_review` gives the reason, and every later word of the provider is recorded after it:

```
curl -s -H "Authorization: Bearer $PAYD_API_TOKEN" http://localhost:8180/v1/payments/<payment id> | jq '{state, direction, amount_minor, currency, attempts, history}'
```

What the ledger did for it. A `WITHDRAWAL_HOLD` with no `WITHDRAWAL_SETTLE` and no `WITHDRAWAL_RELEASE` means the funds are still held; no row at all for a deposit means nothing was credited:

```
psql -c "SELECT kind, amount_minor, currency, created_at FROM ledger.transfer WHERE payment_id = '<payment id>' ORDER BY id"
```

**What the provider really did.** This is the question the review must answer, and only the provider can answer it. Ask it with the attempt's `id`, which was sent as the idempotency key, or with its `provider_ref`. Against the fake providers of this stack:

```
curl -s http://localhost:8190/alpha/v1/charges/<attempt id> | jq
curl -s "http://localhost:8190/bravo/transactions?merchantReference=<attempt id>" | jq
```

Against a real provider it is the provider's back office or its settlement file, looked up by the same two values. A status of "pending" there is not an answer yet: ask again later, or ask the provider's support.

## What to do

Find out what the provider did, write it down with its evidence, and decide:

| The provider says | Deposit | Withdrawal |
|---|---|---|
| succeeded, with the payment's amount | the client is owed the credit | the held funds are owed to the provider's clearing account |
| failed, or it never had the payment | nothing is owed | the held funds are owed back to the client |
| succeeded, with another amount | sort it out with the provider first (a refund or a correction); then decide as above | the same |

**This version cannot carry out that decision.** Settling or releasing the funds of a payment in review must be a deliberate, recorded action: who decided, when, why, and on what evidence from the provider, booked as a ledger transfer and a history line in one transaction. No such action exists yet, and there is no back-office screen. Until there is one, the decision is recorded outside the system, the payment stays in `NEEDS_REVIEW`, the held funds stay held, and the client is told by a person.

The alert stays on for as long as one such payment exists. That is intended.

## What not to do

- Do not change the payment's state, an attempt, a balance or a transfer with SQL. A hand-made transfer has no decision behind it that anyone can read later, and a wrong one breaks the ledger.
- Do not create a second payment "to make up for" the first before the first is settled with the provider. If the provider did pay out, the client is paid twice.
- Do not read "no answer" as "failed". A payout the provider accepted may still arrive.
- Do not release held funds because the client asks. First the provider's answer, then the decision.
