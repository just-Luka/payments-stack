// Package pgstore keeps payments in PostgreSQL, schema "payments". The SQL
// is written by hand; every statement is a constant that can be read on
// its own and tried in psql.
package pgstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// Store implements app.PaymentStore and app.Outbox on a connection pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a store on the pool. The schema must exist (see the
// migrations package).
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// rollbackTimeout bounds the rollback of a transaction whose context has
// already ended.
const rollbackTimeout = 5 * time.Second

// InTx implements app.PaymentStore. The transaction runs at PostgreSQL's
// default level, READ COMMITTED: what must not interleave is kept apart by
// row locks and unique keys, not by the isolation level.
func (s *Store) InTx(ctx context.Context, fn func(tx app.Tx) error) error {
	pgxTx, err := s.pool.Begin(ctx)
	if err != nil {
		return mapError(err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		// The caller's context may be the reason for the rollback, so
		// the rollback gets its own.
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		_ = pgxTx.Rollback(rollbackCtx)
	}()

	t := &tx{tx: pgxTx, ledger: ledger.New(pgxTx)}
	// now() is the start of the transaction, the same for every
	// statement in it.
	if err := pgxTx.QueryRow(ctx, `SELECT now()`).Scan(&t.now); err != nil {
		return mapError(err)
	}
	t.now = t.now.UTC()

	if err := fn(t); err != nil {
		return mapError(err)
	}
	if err := pgxTx.Commit(ctx); err != nil {
		// Whether it committed is not known here. Every caller can run
		// again safely: that is what the unique keys are for.
		return mapError(err)
	}
	committed = true
	return nil
}

// mapError marks the errors that mean "the database cannot serve this
// right now" with app.ErrUnavailable, so that the HTTP layer can answer
// 503 and the consumer can try again. Everything else passes unchanged.
func mapError(err error) error {
	if err == nil || errors.Is(err, app.ErrUnavailable) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case strings.HasPrefix(pgErr.Code, "08"), // connection exception
			pgErr.Code == "57P01", pgErr.Code == "57P02", pgErr.Code == "57P03", // shutting down, starting up
			pgErr.Code == "53300",                        // too many connections
			pgErr.Code == "40001", pgErr.Code == "40P01", // serialization failure, deadlock: safe to run again
			// The server gave up on the statement: its time limit ran
			// out, or an operator cancelled it. The transaction is rolled
			// back; running it again is right.
			pgErr.Code == "57014":
			return unavailable(err)
		}
		return err
	}
	if errors.Is(err, context.Canceled) {
		return err // the caller left; nothing is wrong with the database
	}
	for inner := err; inner != nil; inner = errors.Unwrap(inner) {
		if inner.Error() == closedPool {
			// The pool was closed under a late request, during shutdown.
			return unavailable(err)
		}
	}
	var (
		connectErr *pgconn.ConnectError
		netErr     net.Error
	)
	switch {
	case errors.As(err, &connectErr), errors.As(err, &netErr),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF),
		errors.Is(err, context.DeadlineExceeded),
		pgconn.SafeToRetry(err), pgconn.Timeout(err):
		return unavailable(err)
	}
	return err
}

// closedPool is the text of the error the connection pool returns once it
// was closed. The pool's own package is not a direct dependency of this
// module, so the error is recognised by its text; a test closes a pool and
// so keeps this in step with the library.
const closedPool = "closed pool"

func unavailable(err error) error { return fmt.Errorf("%w: %w", app.ErrUnavailable, err) }

// --- reads outside a transaction ---------------------------------------------

const paymentColumns = `
	id, account_id, direction, amount_minor, currency, method, instrument_token,
	state, failure_code, created_at, updated_at, deadline_at, next_action_at,
	event_seq, history_seq`

const attemptColumns = `
	id, payment_id, seq, provider, state, routing_reason, provider_ref, failure_code,
	initiate_calls, initiate_tries, status_tries, created_at, updated_at`

const (
	sqlPaymentByID = `SELECT` + paymentColumns + ` FROM payments.payment WHERE id = $1`

	sqlAttemptsOfPayment = `SELECT` + attemptColumns + ` FROM payments.attempt WHERE payment_id = $1 ORDER BY seq`

	sqlHistoryOfPayment = `
		SELECT seq, at, type, detail
		FROM payments.payment_event
		WHERE payment_id = $1
		ORDER BY seq`

	sqlCountNeedsReview = `SELECT count(*) FROM payments.payment WHERE state = 'NEEDS_REVIEW'`
)

// querier is what a pool and a transaction have in common.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Payment implements app.PaymentStore.
func (s *Store) Payment(ctx context.Context, id string) (app.PaymentDetails, error) {
	var d app.PaymentDetails
	// One transaction, so that the payment, its attempts and its history
	// are of one moment. Read only: it can never hold anyone up for long.
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		if d.Payment, err = scanPayment(tx.QueryRow(ctx, sqlPaymentByID, id)); err != nil {
			return err
		}
		if d.Attempts, err = attemptsOf(ctx, tx, id); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, sqlHistoryOfPayment, id)
		if err != nil {
			return err
		}
		d.History, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.HistoryEntry, error) {
			var h domain.HistoryEntry
			err := row.Scan(&h.Seq, &h.At, &h.Type, &h.Detail)
			h.At = h.At.UTC()
			return h, err
		})
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return app.PaymentDetails{}, app.ErrNotFound
	}
	return d, mapError(err)
}

// Ledger implements app.PaymentStore.
func (s *Store) Ledger() ledger.Reader { return reader{ledger.NewReader(s.pool)} }

// reader marks the ledger's errors like the store's own.
type reader struct{ inner ledger.Reader }

func (r reader) Balances(ctx context.Context, clientID string) ([]ledger.Balance, error) {
	out, err := r.inner.Balances(ctx, clientID)
	return out, mapError(err)
}

func (r reader) Totals(ctx context.Context) ([]ledger.Total, error) {
	out, err := r.inner.Totals(ctx)
	return out, mapError(err)
}

// NeedsReview implements app.PaymentStore.
func (s *Store) NeedsReview(ctx context.Context) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, sqlCountNeedsReview).Scan(&n)
	return n, mapError(err)
}

// Ping implements app.PaymentStore.
func (s *Store) Ping(ctx context.Context) error { return mapError(s.pool.Ping(ctx)) }

// --- scanning ----------------------------------------------------------------

func scanPayment(row pgx.Row) (domain.Payment, error) {
	var (
		p                         domain.Payment
		direction, method, state  string
		token                     string
		nextActionAt              *time.Time
		createdAt, updatedAt, due time.Time
	)
	err := row.Scan(&p.ID, &p.AccountID, &direction, &p.AmountMinor, &p.Currency, &method, &token,
		&state, &p.FailureCode, &createdAt, &updatedAt, &due, &nextActionAt,
		&p.EventSeq, &p.HistorySeq)
	if err != nil {
		return domain.Payment{}, err
	}
	p.Direction, p.Method, p.State = domain.Direction(direction), domain.Method(method), domain.PaymentState(state)
	p.InstrumentToken = domain.InstrumentToken(token)
	// pgx hands times back in the local zone; the service speaks UTC.
	p.CreatedAt, p.UpdatedAt, p.Deadline = createdAt.UTC(), updatedAt.UTC(), due.UTC()
	if nextActionAt != nil {
		p.NextActionAt = nextActionAt.UTC()
	}
	return p, nil
}

func scanAttempt(row pgx.CollectableRow) (domain.Attempt, error) {
	var (
		a     domain.Attempt
		state string
	)
	err := row.Scan(&a.ID, &a.PaymentID, &a.Seq, &a.Provider, &state, &a.RoutingReason, &a.ProviderRef, &a.FailureCode,
		&a.InitiateCalls, &a.InitiateTries, &a.StatusTries, &a.CreatedAt, &a.UpdatedAt)
	a.State = domain.AttemptState(state)
	a.CreatedAt, a.UpdatedAt = a.CreatedAt.UTC(), a.UpdatedAt.UTC()
	return a, err
}

func attemptsOf(ctx context.Context, q querier, paymentID string) ([]domain.Attempt, error) {
	rows, err := q.Query(ctx, sqlAttemptsOfPayment, paymentID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanAttempt)
}

// nullable turns the zero time into NULL.
func nullable(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
