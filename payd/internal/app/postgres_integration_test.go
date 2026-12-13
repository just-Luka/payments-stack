//go:build integration

package app_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/just-Luka/payments-stack/internal/testkit"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/pgstore"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
	"github.com/just-Luka/payments-stack/payd/migrations"
)

// With the build tag every scenario of this package, and the property
// test, also runs against PostgreSQL: the store in memory is the model,
// this is the proof that the real one keeps the same rules.

var server *testkit.Postgres

func TestMain(m *testing.M) { os.Exit(runWithPostgres(m)) }

func runWithPostgres(m *testing.M) int {
	var err error
	server, err = testkit.StartPostgres(context.Background())
	defer func() {
		if err := server.Stop(context.Background()); err != nil {
			fmt.Fprintln(os.Stderr, "stop postgres:", err)
		}
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	environments = append(environments, environment{name: "postgres", make: newPostgresEnv, propertyChecks: 25})
	return m.Run()
}

// pools remembers the pool behind each PostgreSQL environment, for the
// tests below that reach past the store.
var pools sync.Map // *env -> *pgxpool.Pool

func newPostgresEnv(t testing.TB) *env {
	t.Helper()
	pool := server.Database(t, migrations.Apply)
	store := pgstore.New(pool)
	e := &env{store: store, outbox: store}
	pools.Store(e, pool)
	t.Cleanup(func() { pools.Delete(e) })

	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	// The database's clock cannot be moved, so everything the store has
	// scheduled or stamped is moved back instead: what is to come gets
	// nearer and what has happened gets older. No production code knows
	// of this.
	e.pass = func(d time.Duration) {
		exec(`UPDATE payments.payment
		      SET next_action_at = next_action_at - $1::interval,
		          deadline_at    = deadline_at    - $1::interval,
		          claimed_until  = claimed_until  - $1::interval,
		          created_at     = created_at     - $1::interval,
		          updated_at     = updated_at     - $1::interval`, d)
		exec(`UPDATE payments.attempt
		      SET created_at = created_at - $1::interval,
		          updated_at = updated_at - $1::interval`, d)
		exec(`UPDATE payments.payment_event SET at = at - $1::interval`, d)
		exec(`UPDATE payments.outbox
		      SET created_at    = created_at    - $1::interval,
		          claimed_until = claimed_until - $1::interval`, d)
	}
	e.reset = func() {
		exec(`TRUNCATE payments.outbox, payments.inbox, payments.payment_event, payments.attempt,
		               payments.payment, ledger.transfer, ledger.account RESTART IDENTITY`)
	}
	e.ledger = func() ([]ledger.AccountState, []ledger.TransferState) {
		t.Helper()
		accounts := collect(t, pool, `SELECT id, owner_type, owner_id, kind, currency, balance_minor FROM ledger.account ORDER BY id`,
			func(row pgx.CollectableRow) (a ledger.AccountState, err error) {
				err = row.Scan(&a.ID, &a.Ref.OwnerType, &a.Ref.OwnerID, &a.Ref.Kind, &a.Ref.Currency, &a.BalanceMinor)
				return a, err
			})
		transfers := collect(t, pool, `SELECT payment_id::text, kind, from_account, to_account, amount_minor, currency FROM ledger.transfer ORDER BY id`,
			func(row pgx.CollectableRow) (tr ledger.TransferState, err error) {
				err = row.Scan(&tr.PaymentID, &tr.Kind, &tr.From, &tr.To, &tr.AmountMinor, &tr.Currency)
				return tr, err
			})
		return accounts, transfers
	}
	e.paymentIDs = func() []string {
		t.Helper()
		return collect(t, pool, `SELECT id::text FROM payments.payment ORDER BY created_at, id`, pgx.RowTo[string])
	}
	e.outboxRows = func() []app.OutboxRow {
		t.Helper()
		return collect(t, pool, `SELECT id, event_id::text, payment_id::text, sequence, payload, created_at FROM payments.outbox ORDER BY id`,
			func(row pgx.CollectableRow) (r app.OutboxRow, err error) {
				err = row.Scan(&r.ID, &r.EventID, &r.PaymentID, &r.Sequence, &r.Payload, &r.CreatedAt)
				r.CreatedAt = r.CreatedAt.UTC()
				return r, err
			})
	}
	return e
}

func collect[T any](t testing.TB, pool *pgxpool.Pool, sql string, scan pgx.RowToFunc[T]) []T {
	t.Helper()
	rows, err := pool.Query(ctx, sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	out, err := pgx.CollectRows(rows, scan)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return out
}

// onPostgres runs a scenario that only makes sense against the real database.
func onPostgres(t *testing.T, scenario func(t *testing.T, f *fixture, pool *pgxpool.Pool)) {
	t.Helper()
	e := newPostgresEnv(t)
	pool, _ := pools.Load(e)
	scenario(t, newFixture(t, e), pool.(*pgxpool.Pool))
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// The partial unique index is the last line behind the state machine:
// whatever the code believes, PostgreSQL does not store a second attempt
// that could still move money. Here the code is bypassed on purpose.
func TestTheDatabaseRefusesASecondLiveAttempt(t *testing.T) {
	onPostgres(t, func(t *testing.T, f *fixture, pool *pgxpool.Pool) {
		p := f.create(domain.Deposit, "acc-1", 1000)
		f.drain()
		first := f.wantAttempts(p.ID, "alpha ACCEPTED")[0]

		insert := func(id, provider, state string, seq int) error {
			_, err := pool.Exec(ctx, `
				INSERT INTO payments.attempt (id, payment_id, seq, provider, state, routing_reason, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, 'forced by a test', now(), now())`, id, p.ID, seq, provider, state)
			return err
		}
		const second = "00000000-0000-4000-8000-0000000000b2"
		for _, state := range []string{"INITIATING", "ACCEPTED", "UNKNOWN", "SUCCEEDED"} {
			if got := sqlState(insert(second, "bravo", state, 2)); got != "23505" {
				t.Errorf("a second attempt in %s next to a live one: SQLSTATE %q, want 23505", state, got)
			}
		}
		// A failed one may stand next to it ...
		if err := insert(second, "bravo", "FAILED", 2); err != nil {
			t.Fatalf("a failed attempt next to a live one: %v", err)
		}
		// ... but it cannot come back to life while the other lives,
		for _, state := range []string{"INITIATING", "ACCEPTED", "UNKNOWN", "SUCCEEDED"} {
			_, err := pool.Exec(ctx, `UPDATE payments.attempt SET state = $2 WHERE id = $1`, second, state)
			if got := sqlState(err); got != "23505" {
				t.Errorf("a failed attempt set to %s next to a live one: SQLSTATE %q, want 23505", state, got)
			}
		}
		// and the same provider is not tried twice for one payment.
		if got := sqlState(insert("00000000-0000-4000-8000-0000000000b3", "alpha", "FAILED", 3)); got != "23505" {
			t.Errorf("a second attempt with the same provider: SQLSTATE %q, want 23505", got)
		}

		// The same through the store, the way a bug in the service would try it.
		err := f.env.store.InTx(ctx, func(tx app.Tx) error {
			return tx.InsertAttempt(ctx, domain.Attempt{
				ID: "00000000-0000-4000-8000-0000000000b4", PaymentID: p.ID, Seq: 3, Provider: "charlie",
				State: domain.AttemptInitiating, RoutingReason: "forced by a test", CreatedAt: time.Now(), UpdatedAt: time.Now(),
			})
		})
		if sqlState(err) != "23505" || errors.Is(err, app.ErrUnavailable) {
			t.Errorf("a second live attempt through the store: %v", err)
		}

		// After all that the payment is what it was, and still completes.
		f.wantAttempts(p.ID, "alpha ACCEPTED", "bravo FAILED")
		if got := f.apply(f.eventFor(p, first, "SUCCEEDED")); got != app.EventApplied {
			t.Fatalf("the success event was %s", got)
		}
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
	})
}

func TestTheDatabaseKeepsAPaymentConsistent(t *testing.T) {
	onPostgres(t, func(t *testing.T, f *fixture, pool *pgxpool.Pool) {
		p := f.create(domain.Deposit, "acc-1", 1000)
		tests := []struct {
			name  string
			sql   string
			state string
		}{
			{"a final payment that is still scheduled", `UPDATE payments.payment SET state = 'COMPLETED' WHERE id = $1`, "23514"},
			{"a payment in progress that nobody will look at", `UPDATE payments.payment SET next_action_at = NULL WHERE id = $1`, "23514"},
			{"a failure code on a payment that did not fail", `UPDATE payments.payment SET failure_code = 'declined' WHERE id = $1`, "23514"},
			{"an unknown state", `UPDATE payments.payment SET state = 'REFUNDED' WHERE id = $1`, "23514"},
			{"an amount of zero", `UPDATE payments.payment SET amount_minor = 0 WHERE id = $1`, "23514"},
			{"a currency in lower case", `UPDATE payments.payment SET currency = 'eur' WHERE id = $1`, "23514"},
			{"a second payment with the same key", `
				INSERT INTO payments.payment (id, account_id, direction, amount_minor, currency, method, instrument_token, state,
				                              idempotency_key, request_hash, created_at, updated_at, deadline_at, next_action_at)
				SELECT '00000000-0000-4000-8000-0000000000c1', account_id, direction, amount_minor, currency, method, instrument_token, state,
				       idempotency_key, request_hash, created_at, updated_at, deadline_at, next_action_at
				FROM payments.payment WHERE id = $1`, "23505"},
			{"a history entry written twice", `
				INSERT INTO payments.payment_event (payment_id, seq, at, type, detail) VALUES ($1, 1, now(), 'payment.created', 'again')`, "23505"},
			{"an outbox row for a sequence that exists", `
				INSERT INTO payments.outbox (payment_id, sequence, event_id, payload)
				VALUES ($1, 1, '00000000-0000-4000-8000-0000000000c2', '{}')`, "23505"},
			{"an attempt for a payment that does not exist", `
				INSERT INTO payments.attempt (id, payment_id, seq, provider, state, routing_reason, created_at, updated_at)
				VALUES ('00000000-0000-4000-8000-0000000000c3', '00000000-0000-4000-8000-0000000000c4', 1, 'alpha', 'FAILED', '', now(), now())
				RETURNING $1::uuid`, "23503"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, err := pool.Exec(ctx, tt.sql, p.ID)
				if got := sqlState(err); got != tt.state {
					t.Errorf("got SQLSTATE %q (%v), want %s", got, err, tt.state)
				}
			})
		}
	})
}

// A provider event and a worker meet on one payment: the event waits for
// the row or the worker skips it, and whichever order they take, the
// deposit is credited exactly once.
func TestAnEventAndAWorkerAtOnceOnPostgres(t *testing.T) {
	onPostgres(t, func(_ *testing.T, f *fixture, _ *pgxpool.Pool) {
		for round := 0; round < 20; round++ {
			account := fmt.Sprintf("acc-%d", round)
			p := f.create(domain.Deposit, account, 700)
			f.drain()
			attempt := f.live(p.ID)
			f.env.pass(testPolicy().StatusAfter) // the status question is due
			f.gateway.ScriptStatus("alpha", apptest.Status(domain.StatusSucceeded, ""))

			event := f.eventFor(p, attempt, "SUCCEEDED")
			var wg sync.WaitGroup
			wg.Add(3)
			go func() { defer wg.Done(); _, _ = f.svc.AdvancePayment(ctx) }()
			go func() { defer wg.Done(); _, _ = f.svc.ApplyProviderEvent(ctx, event) }()
			go func() { defer wg.Done(); _, _ = f.svc.ApplyProviderEvent(ctx, event) }()
			wg.Wait()
			f.drain()

			f.wantState(p.ID, domain.PaymentCompleted)
			f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
			f.wantBalance(account, 700, 0)
		}
	})
}

// When the database drops its connections, the use cases say "unavailable"
// and nothing is half done; the same call, sent again, then finishes.
func TestLostConnectionsAreUnavailableAndTheCallCanBeRepeated(t *testing.T) {
	onPostgres(t, func(t *testing.T, f *fixture, pool *pgxpool.Pool) {
		p := f.create(domain.Deposit, "acc-1", 1000)
		f.drain()
		event := f.eventFor(p, f.live(p.ID), "SUCCEEDED")

		// The pool gets a few idle connections; then the server ends every
		// connection to this database. The pool does not know yet.
		var idle []*pgxpool.Conn
		for range 4 {
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			idle = append(idle, conn)
		}
		for _, conn := range idle {
			conn.Release()
		}
		_, _ = pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database()`)

		unavailable, applied := 0, false
		for try := 0; try < 50 && !applied; try++ {
			result, err := f.svc.ApplyProviderEvent(ctx, event)
			switch {
			case errors.Is(err, app.ErrUnavailable):
				unavailable++
			case err != nil:
				t.Fatalf("try %d: %v; want unavailable or success", try, err)
			default:
				applied = true
				if result.Outcome != app.EventApplied {
					t.Errorf("the event was %s, want applied: no earlier try can have stored it", result.Outcome)
				}
			}
		}
		if !applied || unavailable == 0 {
			t.Fatalf("applied=%v after %d unavailable answers; want at least one, then success", applied, unavailable)
		}
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
		f.wantBalance("acc-1", 1000, 0)
	})
}

func TestAStoppedTransactionSaysUnavailable(t *testing.T) {
	onPostgres(t, func(t *testing.T, f *fixture, pool *pgxpool.Pool) {
		p := f.create(domain.Deposit, "acc-1", 1000)

		// The server ends this very connection in the middle of the
		// transaction, as it does when it shuts down.
		err := f.env.store.InTx(ctx, func(tx app.Tx) error {
			if _, _, err := tx.LockPayment(ctx, p.ID); err != nil {
				return err
			}
			if _, err := pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			                             WHERE datname = current_database() AND state = 'idle in transaction'`); err != nil {
				t.Fatalf("terminate: %v", err)
			}
			_, _, err := tx.LockPayment(ctx, p.ID)
			return err
		})
		if !errors.Is(err, app.ErrUnavailable) {
			t.Fatalf("got %v, want unavailable", err)
		}
		// The pool replaces the connection; the payment is untouched.
		f.wantState(p.ID, domain.PaymentCreated)
		f.drain()
		f.wantAttempts(p.ID, "alpha ACCEPTED")
	})
}

func TestACancelledStatementSaysUnavailable(t *testing.T) {
	onPostgres(t, func(t *testing.T, f *fixture, pool *pgxpool.Pool) {
		p := f.create(domain.Deposit, "acc-1", 1000)

		// Another session holds the payment's row, so the store's
		// statement waits for it.
		holder, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = holder.Rollback(ctx) }()
		if _, err := holder.Exec(ctx, `SELECT 1 FROM payments.payment WHERE id = $1 FOR UPDATE`, p.ID); err != nil {
			t.Fatal(err)
		}

		// The server cancels the statement that waits, as it does for a
		// statement timeout or when an operator asks it to (SQLSTATE 57014).
		done := make(chan struct{})
		cancelled := make(chan int)
		go func() {
			n := 0
			defer func() { cancelled <- n }()
			for {
				var hit bool
				err := pool.QueryRow(ctx, `SELECT coalesce(bool_or(pg_cancel_backend(pid)), false) FROM pg_stat_activity
				                           WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&hit)
				if err == nil && hit {
					n++
				}
				select {
				case <-done:
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
		}()
		err = f.env.store.InTx(ctx, func(tx app.Tx) error {
			_, _, err := tx.LockPayment(ctx, p.ID)
			return err
		})
		close(done)
		if n := <-cancelled; n == 0 {
			t.Fatal("no statement was cancelled: the test proved nothing")
		}
		if !errors.Is(err, app.ErrUnavailable) {
			t.Fatalf("got %v, want unavailable", err)
		}
		if sqlState(err) != "57014" {
			t.Fatalf("the error is not the cancelled statement's: %v", err)
		}

		// Nothing was written, and once the row is free the payment goes on.
		if err := holder.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		f.wantState(p.ID, domain.PaymentCreated)
		f.drain()
		f.wantAttempts(p.ID, "alpha ACCEPTED")
	})
}
