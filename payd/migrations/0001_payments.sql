-- Schema "payments": the payments, their attempts and history, and the two
-- tables that make event handling safe (inbox and outbox).

CREATE SCHEMA payments;

CREATE TABLE payments.payment (
    id               uuid        PRIMARY KEY,
    account_id       text        NOT NULL CHECK (account_id ~ '^[A-Za-z0-9_-]{1,64}$'),
    direction        text        NOT NULL CHECK (direction IN ('DEPOSIT', 'WITHDRAWAL')),
    amount_minor     bigint      NOT NULL CHECK (amount_minor > 0),
    currency         text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    method           text        NOT NULL CHECK (method IN ('CARD', 'BANK_TRANSFER', 'EWALLET')),
    instrument_token text        NOT NULL,
    state            text        NOT NULL CHECK (state IN ('CREATED', 'PROCESSING', 'COMPLETED', 'FAILED', 'NEEDS_REVIEW')),
    failure_code     text        NOT NULL DEFAULT '',
    -- The client's Idempotency-Key and a hash of the request it came with.
    idempotency_key  text        NOT NULL,
    request_hash     text        NOT NULL,
    created_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL,
    -- A payment that is not final at this time goes to review.
    deadline_at      timestamptz NOT NULL,
    -- When the saga runner must look at the payment again.
    next_action_at   timestamptz,
    -- A worker's claim: until when, and whose.
    claimed_until    timestamptz,
    claim_token      uuid,
    -- The last used sequence of the payment's events and of its history.
    event_seq        bigint      NOT NULL DEFAULT 0,
    history_seq      bigint      NOT NULL DEFAULT 0,
    -- A payment that is not final always has a next action time, so the
    -- runner cannot lose it; a final one has none, so nobody touches it.
    CONSTRAINT payment_scheduled_unless_final
        CHECK ((state IN ('COMPLETED', 'FAILED', 'NEEDS_REVIEW')) = (next_action_at IS NULL)),
    CONSTRAINT payment_failure_code_only_when_failed
        CHECK (failure_code = '' OR state = 'FAILED')
);

-- Idempotency of POST /v1/payments: one payment per key. Of two requests
-- with the same key that race, the second waits on this index and then
-- reads the first one's row.
CREATE UNIQUE INDEX payment_idempotency_key ON payments.payment (idempotency_key);

-- Serves the saga runner's claim query: the due payments, oldest first.
-- It is partial because final payments, which are most of the table after
-- a while, are never due.
CREATE INDEX payment_due ON payments.payment (next_action_at) WHERE next_action_at IS NOT NULL;

-- Serves the gauge of payments that wait for a person. Partial: such
-- payments are few.
CREATE INDEX payment_needs_review ON payments.payment (id) WHERE state = 'NEEDS_REVIEW';

CREATE TABLE payments.attempt (
    id             uuid        PRIMARY KEY,
    payment_id     uuid        NOT NULL REFERENCES payments.payment (id),
    -- Position among the payment's attempts, from 1.
    seq            integer     NOT NULL CHECK (seq >= 1),
    provider       text        NOT NULL CHECK (provider ~ '^[a-z][a-z0-9_-]{0,31}$'),
    state          text        NOT NULL CHECK (state IN ('INITIATING', 'ACCEPTED', 'UNKNOWN', 'SUCCEEDED', 'FAILED')),
    routing_reason text        NOT NULL,
    provider_ref   text        NOT NULL DEFAULT '',
    failure_code   text        NOT NULL DEFAULT '',
    -- Initiate calls sent, and how many came back as "not taken". A gap
    -- means a call whose answer was never stored.
    initiate_calls integer     NOT NULL DEFAULT 0 CHECK (initiate_calls >= 0),
    initiate_tries integer     NOT NULL DEFAULT 0 CHECK (initiate_tries >= 0),
    status_tries   integer     NOT NULL DEFAULT 0 CHECK (status_tries >= 0),
    created_at     timestamptz NOT NULL,
    updated_at     timestamptz NOT NULL,
    -- Also the index that reads a payment's attempts in order.
    CONSTRAINT attempt_payment_seq UNIQUE (payment_id, seq),
    -- A provider is tried once per payment.
    CONSTRAINT attempt_payment_provider UNIQUE (payment_id, provider)
);

-- The rule "at most one live attempt per payment", kept by the database:
-- a payment has at most one attempt that has not definitely failed. That
-- covers a second live attempt, a second success, and a new attempt next
-- to a success. A second provider can be tried only after the first
-- attempt is FAILED.
CREATE UNIQUE INDEX attempt_one_not_failed ON payments.attempt (payment_id) WHERE state <> 'FAILED';

-- The history of a payment, as shown by GET /v1/payments/{id}. The primary
-- key reads it in order, and makes writing an entry twice impossible.
CREATE TABLE payments.payment_event (
    payment_id uuid        NOT NULL REFERENCES payments.payment (id),
    seq        bigint      NOT NULL CHECK (seq >= 1),
    at         timestamptz NOT NULL,
    type       text        NOT NULL,
    detail     text        NOT NULL,
    PRIMARY KEY (payment_id, seq)
);

-- Provider events that were processed. The primary key is the whole point:
-- inserting an event_id that is there already does nothing, and the
-- consumer then knows the event is a copy.
CREATE TABLE payments.inbox (
    event_id    text        PRIMARY KEY,
    payment_id  uuid        NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- Payment events to publish. A row is written in the transaction that
-- changes the payment and is published afterwards by a relay.
CREATE TABLE payments.outbox (
    id            bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id    uuid        NOT NULL REFERENCES payments.payment (id),
    -- Rises by one per payment, from 1.
    sequence      bigint      NOT NULL CHECK (sequence >= 1),
    event_id      uuid        NOT NULL UNIQUE,
    -- The event as it goes on the wire.
    payload       json        NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    -- A relay's claim: until when, and whose.
    claimed_until timestamptz,
    claim_token   uuid,
    sent_at       timestamptz,
    -- One event per sequence. It also finds, for the ordering rule, a
    -- payment's earlier rows.
    CONSTRAINT outbox_payment_sequence UNIQUE (payment_id, sequence)
);

-- Serves the relay's claim query and the backlog gauges: the rows not yet
-- sent, oldest first. Partial, so its size follows the backlog and not the
-- table.
CREATE INDEX outbox_unsent ON payments.outbox (id) WHERE sent_at IS NULL;
