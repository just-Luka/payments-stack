-- Schema "ledger": accounts with balances, and the transfers that changed
-- them. Nothing here refers to schema "payments"; payment_id is only a key.

CREATE SCHEMA ledger;

CREATE TABLE ledger.account (
    id            bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_type    text        NOT NULL CHECK (owner_type IN ('CLIENT', 'PROVIDER')),
    owner_id      text        NOT NULL CHECK (owner_id <> ''),
    kind          text        NOT NULL CHECK (kind IN ('available', 'held', 'clearing')),
    currency      text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    balance_minor bigint      NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    -- One account per owner, kind and currency. Creating an account on
    -- first use relies on it, and so does reading a client's balances.
    CONSTRAINT account_owner_kind_currency UNIQUE (owner_type, owner_id, kind, currency),
    CONSTRAINT account_kind_fits_owner CHECK (
        (owner_type = 'CLIENT' AND kind IN ('available', 'held'))
        OR (owner_type = 'PROVIDER' AND kind = 'clearing')),
    -- The guard behind the conditional debit: whatever the code does, a
    -- client account cannot go below zero. A clearing account can.
    CONSTRAINT account_client_not_negative CHECK (owner_type = 'PROVIDER' OR balance_minor >= 0)
);

CREATE TABLE ledger.transfer (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id   uuid        NOT NULL,
    kind         text        NOT NULL CHECK (kind IN ('DEPOSIT_SETTLE', 'WITHDRAWAL_HOLD', 'WITHDRAWAL_SETTLE', 'WITHDRAWAL_RELEASE')),
    from_account bigint      NOT NULL REFERENCES ledger.account (id),
    to_account   bigint      NOT NULL REFERENCES ledger.account (id),
    amount_minor bigint      NOT NULL CHECK (amount_minor > 0),
    currency     text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT transfer_two_accounts CHECK (from_account <> to_account),
    -- Asking for a transfer twice moves money once. Also the index that
    -- reads a payment's transfers.
    CONSTRAINT transfer_payment_kind UNIQUE (payment_id, kind)
);

-- A withdrawal's hold ends one way: settled or released, never both.
CREATE UNIQUE INDEX transfer_hold_ends_once ON ledger.transfer (payment_id)
    WHERE kind IN ('WITHDRAWAL_SETTLE', 'WITHDRAWAL_RELEASE');
