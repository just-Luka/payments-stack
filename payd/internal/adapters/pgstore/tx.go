package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// tx is one open transaction. It implements app.Tx.
type tx struct {
	tx     pgx.Tx
	ledger *ledger.Postgres
	now    time.Time
}

func (t *tx) Now() time.Time     { return t.now }
func (t *tx) Ledger() app.Ledger { return t.ledger }

const (
	// Two requests with one key: the second waits here until the first
	// commits or rolls back, and then either does nothing or inserts.
	sqlInsertPayment = `
		INSERT INTO payments.payment (
			id, account_id, direction, amount_minor, currency, method, instrument_token,
			state, failure_code, idempotency_key, request_hash,
			created_at, updated_at, deadline_at, next_action_at, event_seq, history_seq)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		ON CONFLICT (idempotency_key) DO NOTHING`

	sqlPaymentByKey = `SELECT` + paymentColumns + `, request_hash FROM payments.payment WHERE idempotency_key = $1`

	sqlLockPayment = `SELECT` + paymentColumns + ` FROM payments.payment WHERE id = $1 FOR UPDATE`

	// The claim. A payment is due when its next action time has come and
	// no live claim is on it. SKIP LOCKED makes workers pass over a row
	// another worker (or a provider event) holds at this instant instead
	// of queueing behind it. The claim's end is set from the database
	// clock, so workers with different clocks agree on it.
	sqlClaimDue = `
		WITH due AS (
			SELECT id AS due_id
			FROM payments.payment
			WHERE next_action_at IS NOT NULL
			  AND next_action_at <= now()
			  AND (claimed_until IS NULL OR claimed_until < now())
			ORDER BY next_action_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE payments.payment
		SET claimed_until = now() + $2::interval, claim_token = $1
		FROM due
		WHERE id = due_id
		RETURNING` + paymentColumns

	// The token is the whole check: a claim that ran out but that nobody
	// took over is still this worker's, and its answer is still wanted.
	sqlLockClaimed = `
		UPDATE payments.payment
		SET claimed_until = now() + $3::interval
		WHERE id = $1 AND claim_token = $2
		RETURNING` + paymentColumns

	sqlReleaseClaim = `
		UPDATE payments.payment
		SET claimed_until = NULL, claim_token = NULL
		WHERE id = $1 AND claim_token = $2`

	sqlSavePayment = `
		UPDATE payments.payment
		SET state = $2, failure_code = $3, next_action_at = $4,
		    event_seq = $5, history_seq = $6, updated_at = $7
		WHERE id = $1`

	sqlInsertAttempt = `
		INSERT INTO payments.attempt (
			id, payment_id, seq, provider, state, routing_reason, provider_ref, failure_code,
			initiate_calls, initiate_tries, status_tries, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (id) DO NOTHING`

	sqlSaveAttempt = `
		UPDATE payments.attempt
		SET state = $2, provider_ref = $3, failure_code = $4,
		    initiate_tries = $5, status_tries = $6, updated_at = $7
		WHERE id = $1`

	sqlNoteInitiateCall = `
		UPDATE payments.attempt
		SET initiate_calls = initiate_calls + 1
		WHERE id = $1`

	sqlAppendHistory = `
		INSERT INTO payments.payment_event (payment_id, seq, at, type, detail)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (payment_id, seq) DO NOTHING`

	sqlAppendOutbox = `
		INSERT INTO payments.outbox (payment_id, sequence, event_id, payload)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (payment_id, sequence) DO NOTHING`

	// A copy of an event waits here for the transaction that has the
	// first one, and then inserts nothing.
	sqlInsertInbox = `
		INSERT INTO payments.inbox (event_id, payment_id)
		VALUES ($1, $2)
		ON CONFLICT (event_id) DO NOTHING`
)

func (t *tx) InsertPayment(ctx context.Context, p domain.Payment, key, requestHash string) (bool, error) {
	tag, err := t.tx.Exec(ctx, sqlInsertPayment,
		p.ID, p.AccountID, string(p.Direction), p.AmountMinor, p.Currency, string(p.Method), p.InstrumentToken.Reveal(),
		string(p.State), p.FailureCode, key, requestHash,
		p.CreatedAt, p.UpdatedAt, p.Deadline, nullable(p.NextActionAt), p.EventSeq, p.HistorySeq)
	if err != nil {
		return false, fmt.Errorf("insert payment: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (t *tx) PaymentByKey(ctx context.Context, key string) (domain.Payment, string, bool, error) {
	rows, err := t.tx.Query(ctx, sqlPaymentByKey, key)
	if err != nil {
		return domain.Payment{}, "", false, fmt.Errorf("payment by key: %w", err)
	}
	type keyed struct {
		p    domain.Payment
		hash string
	}
	found, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (keyed, error) {
		var k keyed
		var err error
		k.p, err = scanPayment(extraColumn{row, &k.hash})
		return k, err
	})
	if err != nil {
		return domain.Payment{}, "", false, fmt.Errorf("payment by key: %w", err)
	}
	if len(found) == 0 {
		return domain.Payment{}, "", false, nil
	}
	return found[0].p, found[0].hash, true, nil
}

// extraColumn lets scanPayment read a row that has one more column.
type extraColumn struct {
	row   pgx.Row
	extra any
}

func (e extraColumn) Scan(dest ...any) error { return e.row.Scan(append(dest, e.extra)...) }

func (t *tx) LockPayment(ctx context.Context, id string) (domain.Payment, []domain.Attempt, error) {
	return t.withAttempts(ctx, "lock payment", app.ErrNotFound, sqlLockPayment, id)
}

func (t *tx) ClaimDue(ctx context.Context, token string, ttl time.Duration) (domain.Payment, []domain.Attempt, bool, error) {
	p, attempts, err := t.withAttempts(ctx, "claim due payment", pgx.ErrNoRows, sqlClaimDue, token, ttl)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Payment{}, nil, false, nil
	}
	return p, attempts, err == nil, err
}

func (t *tx) LockClaimed(ctx context.Context, id, token string, ttl time.Duration) (domain.Payment, []domain.Attempt, error) {
	return t.withAttempts(ctx, "lock claimed payment", app.ErrClaimLost, sqlLockClaimed, id, token, ttl)
}

// withAttempts runs a statement that returns one payment, locked, and
// reads its attempts. The attempts need no lock of their own: whoever
// changes them holds the payment's row lock first.
func (t *tx) withAttempts(ctx context.Context, what string, none error, sql string, args ...any) (domain.Payment, []domain.Attempt, error) {
	p, err := scanPayment(t.tx.QueryRow(ctx, sql, args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Payment{}, nil, none
	}
	if err != nil {
		return domain.Payment{}, nil, fmt.Errorf("%s: %w", what, err)
	}
	attempts, err := attemptsOf(ctx, t.tx, p.ID)
	if err != nil {
		return domain.Payment{}, nil, fmt.Errorf("%s: attempts: %w", what, err)
	}
	return p, attempts, nil
}

func (t *tx) ReleaseClaim(ctx context.Context, id, token string) error {
	if _, err := t.tx.Exec(ctx, sqlReleaseClaim, id, token); err != nil {
		return fmt.Errorf("release claim: %w", err)
	}
	return nil
}

func (t *tx) SavePayment(ctx context.Context, p domain.Payment) error {
	return t.one(ctx, "save payment", sqlSavePayment,
		p.ID, string(p.State), p.FailureCode, nullable(p.NextActionAt), p.EventSeq, p.HistorySeq, p.UpdatedAt)
}

func (t *tx) InsertAttempt(ctx context.Context, a domain.Attempt) error {
	_, err := t.tx.Exec(ctx, sqlInsertAttempt,
		a.ID, a.PaymentID, a.Seq, a.Provider, string(a.State), a.RoutingReason, a.ProviderRef, a.FailureCode,
		a.InitiateCalls, a.InitiateTries, a.StatusTries, a.CreatedAt, a.UpdatedAt)
	if err != nil {
		return fmt.Errorf("insert attempt: %w", err)
	}
	return nil
}

func (t *tx) SaveAttempt(ctx context.Context, a domain.Attempt) error {
	return t.one(ctx, "save attempt", sqlSaveAttempt,
		a.ID, string(a.State), a.ProviderRef, a.FailureCode, a.InitiateTries, a.StatusTries, a.UpdatedAt)
}

func (t *tx) NoteInitiateCall(ctx context.Context, attemptID string) error {
	return t.one(ctx, "note initiate call", sqlNoteInitiateCall, attemptID)
}

// one runs a statement that must change exactly one row.
func (t *tx) one(ctx context.Context, what, sql string, args ...any) error {
	tag, err := t.tx.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%s: %d rows changed, want 1", what, tag.RowsAffected())
	}
	return nil
}

func (t *tx) AppendHistory(ctx context.Context, paymentID string, h domain.HistoryEntry) error {
	if _, err := t.tx.Exec(ctx, sqlAppendHistory, paymentID, h.Seq, h.At, h.Type, h.Detail); err != nil {
		return fmt.Errorf("append history: %w", err)
	}
	return nil
}

func (t *tx) AppendOutbox(ctx context.Context, e app.OutboxEvent) error {
	if _, err := t.tx.Exec(ctx, sqlAppendOutbox, e.PaymentID, e.Sequence, e.EventID, e.Payload); err != nil {
		return fmt.Errorf("append outbox: %w", err)
	}
	return nil
}

func (t *tx) InsertInbox(ctx context.Context, eventID, paymentID string) (bool, error) {
	tag, err := t.tx.Exec(ctx, sqlInsertInbox, eventID, paymentID)
	if err != nil {
		return false, fmt.Errorf("insert inbox: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
