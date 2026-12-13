package pgstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

func TestMapError(t *testing.T) {
	pg := func(code string) error { return &pgconn.PgError{Code: code, Message: "from the server"} }
	tests := []struct {
		name        string
		err         error
		unavailable bool
	}{
		// The database cannot serve this right now: 503, try again.
		{"connection exception", pg("08006"), true},
		{"connection does not exist", pg("08003"), true},
		{"admin shutdown", pg("57P01"), true},
		{"crash shutdown", pg("57P02"), true},
		{"cannot connect now", pg("57P03"), true},
		{"too many connections", pg("53300"), true},
		{"serialization failure", pg("40001"), true},
		{"deadlock detected", pg("40P01"), true},
		{"statement cancelled by the server", pg("57014"), true},
		{"closed pool", errors.New("closed pool"), true},
		{"closed pool, wrapped", fmt.Errorf("begin: %w", errors.New("closed pool")), true},
		{"wrapped by the store", fmt.Errorf("lock payment: %w", pg("57P01")), true},
		{"connection refused", &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}, true},
		{"no such host", &net.DNSError{Err: "no such host", Name: "db.invalid", IsNotFound: true}, true},
		{"connection closed by the server", io.ErrUnexpectedEOF, true},
		{"end of stream", fmt.Errorf("read: %w", io.EOF), true},
		{"the request's deadline passed while waiting", context.DeadlineExceeded, true},

		// Something is wrong with the statement or the data: a 500 that
		// someone must look at, however often it is sent again.
		{"unique violation", pg("23505"), false},
		{"check violation", pg("23514"), false},
		{"syntax error", pg("42601"), false},
		{"undefined table", pg("42P01"), false},
		{"numeric value out of range", pg("22003"), false},
		{"no rows", pgx.ErrNoRows, false},
		{"a plain error", errors.New("boom"), false},
		// The caller left. Nothing is wrong with the database.
		{"cancelled request", context.Canceled, false},
		{"cancelled request, wrapped", fmt.Errorf("begin: %w", context.Canceled), false},
		// What the use cases themselves say passes through.
		{"not found", app.ErrNotFound, false},
		{"claim lost", app.ErrClaimLost, false},
		{"insufficient funds", fmt.Errorf("hold: %w", ledger.ErrInsufficientFunds), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mapError(tt.err)
			if errors.Is(got, app.ErrUnavailable) != tt.unavailable {
				t.Fatalf("mapError(%v) = %v; unavailable should be %v", tt.err, got, tt.unavailable)
			}
			if !errors.Is(got, tt.err) {
				t.Errorf("the cause is lost: %v", got)
			}
			if !tt.unavailable && got != tt.err { //nolint:errorlint // identity is the point: nothing was wrapped
				t.Errorf("an error that is not about availability was changed: %v", got)
			}
		})
	}
}

func TestMapErrorLeavesNilAndDoesNotWrapTwice(t *testing.T) {
	if mapError(nil) != nil {
		t.Error("nil became an error")
	}
	once := mapError(io.ErrUnexpectedEOF)
	if twice := mapError(once); twice != once { //nolint:errorlint // identity is the point
		t.Errorf("wrapped twice: %v", twice)
	}
}

// A database that is not there at all: every entry point of the store
// says "unavailable", none of them hangs or panics.
func TestEveryEntryPointSaysUnavailableWithoutADatabase(t *testing.T) {
	// A port nobody listens on.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(context.Background(), "postgres://test:test@"+address+"/payd?sslmode=disable&connect_timeout=2")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	everyEntryPointSaysUnavailable(t, New(pool))
}

// A pool that was closed, as at the end of a shutdown: a request that
// still arrives is told "unavailable", not handed an error nobody maps.
// The pool reports this with an error of its own package, which the store
// knows by its text; this test fails if the library changes that text.
func TestEveryEntryPointSaysUnavailableOnAClosedPool(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://test:test@127.0.0.1:1/payd?sslmode=disable&connect_timeout=2")
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	if _, err := pool.Acquire(context.Background()); err == nil || err.Error() != closedPool {
		t.Fatalf("a closed pool answers %v; the store expects %q", err, closedPool)
	}
	everyEntryPointSaysUnavailable(t, New(pool))
}

func everyEntryPointSaysUnavailable(t *testing.T, store *Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const id = "00000000-0000-4000-8000-000000000001"
	calls := map[string]func() error{
		"InTx": func() error {
			return store.InTx(ctx, func(app.Tx) error { t.Error("the transaction ran"); return nil })
		},
		"Payment": func() error { _, err := store.Payment(ctx, id); return err },
		"Ping":    func() error { return store.Ping(ctx) },
		"NeedsReview": func() error {
			_, err := store.NeedsReview(ctx)
			return err
		},
		"Balances":     func() error { _, err := store.Ledger().Balances(ctx, "acc-1"); return err },
		"Totals":       func() error { _, err := store.Ledger().Totals(ctx); return err },
		"ClaimOutbox":  func() error { _, err := store.ClaimOutbox(ctx, id, 10, time.Minute); return err },
		"MarkSent":     func() error { _, err := store.MarkOutboxSent(ctx, id, []int64{1}); return err },
		"ReleaseOutbx": func() error { return store.ReleaseOutbox(ctx, id, []int64{1}) },
		"OutboxStats":  func() error { _, err := store.OutboxStats(ctx); return err },
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, app.ErrUnavailable) {
			t.Errorf("%s: %v, want unavailable", name, err)
		}
	}
}

func TestNullable(t *testing.T) {
	if nullable(time.Time{}) != nil {
		t.Error("the zero time is not NULL")
	}
	now := time.Now()
	if got := nullable(now); got == nil || !got.Equal(now) {
		t.Errorf("got %v, want %v", got, now)
	}
}
