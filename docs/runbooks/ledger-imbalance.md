# LedgerImbalance

Severity: page.

## What it means

All ledger balances of one currency no longer add up to zero. `payd` adds them up periodically and reports the sum as `payd_ledger_imbalance_minor{currency}`.

Every transfer takes an amount from one account and gives the same amount to another, in one database transaction, so no code path of `payd` can cause this. Something else did: a balance changed by hand, a restore that brought back accounts and transfers from different moments, or a bug in the ledger. Until it is known which, no number in the ledger can be trusted.

## How to check

The sum per currency, straight from the database:

```
psql -c "SELECT currency, sum(balance_minor) AS sum_minor FROM ledger.account GROUP BY currency ORDER BY currency"
```

The accounts whose balance is not what their transfers add up to. Every balance starts at zero and only transfers change it, so this list should be empty:

```
psql -c "
SELECT a.id, a.owner_type, a.owner_id, a.kind, a.currency,
       a.balance_minor, coalesce(t.net, 0) AS from_transfers, a.updated_at
FROM ledger.account a
LEFT JOIN (
    SELECT account, sum(delta) AS net
    FROM (
        SELECT to_account AS account, amount_minor AS delta FROM ledger.transfer
        UNION ALL
        SELECT from_account, -amount_minor FROM ledger.transfer
    ) moves
    GROUP BY account
) t ON t.account = a.id
WHERE a.balance_minor <> coalesce(t.net, 0)
ORDER BY a.id"
```

Transfers booked in another currency than their accounts. Also empty when all is well:

```
psql -c "
SELECT t.id, t.payment_id, t.kind, t.currency, f.currency AS from_currency, o.currency AS to_currency
FROM ledger.transfer t
JOIN ledger.account f ON f.id = t.from_account
JOIN ledger.account o ON o.id = t.to_account
WHERE t.currency <> f.currency OR t.currency <> o.currency"
```

The last transfers of an account that the first query named:

```
psql -c "SELECT * FROM ledger.transfer WHERE from_account = <id> OR to_account = <id> ORDER BY id DESC LIMIT 20"
```

## What to do

1. Stop money from moving: `docker compose stop payd`. Nothing is lost by this. Payments that are not final wait in the database, provider events wait in Kafka, and providers keep their own records.
2. Keep the evidence. Take a dump before anything else: `docker compose exec -T postgres pg_dump -U payd payd > ledger-incident.sql`.
3. Find the account with the queries above, and find out what changed it. `updated_at` of the account and the PostgreSQL log give the time.
4. If the first query is empty and the sum is still not zero, the transfers themselves are wrong. That is a bug in the ledger: keep `payd` stopped and treat it as one.
5. A correction is a decision of two people, written down with its reason. This version has no tool that books a correction; until one exists, the finding and the decision are recorded outside the system and `payd` stays stopped.

## What not to do

- Do not change a balance so that the sum is zero again. That hides the fault and keeps the wrong number.
- Do not delete or edit transfer rows. They are the only record of what happened.
- Do not restart `payd` to see whether the alert goes away. The check will report the same sum.
- Do not silence the alert without a written reason.
