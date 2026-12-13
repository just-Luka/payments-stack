//go:build integration

package ledger_test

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
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
	"github.com/just-Luka/payments-stack/payd/migrations"
)

var server *testkit.Postgres

func TestMain(m *testing.M) { os.Exit(runWithPostgres(m)) }

func runWithPostgres(m *testing.M) int {
	ctx := context.Background()
	var err error
	server, err = testkit.StartPostgres(ctx)
	defer func() {
		if err := server.Stop(context.Background()); err != nil {
			fmt.Fprintln(os.Stderr, "stop postgres:", err)
		}
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	// Every rule of ledger_test.go now also runs against PostgreSQL.
	books = append(books, struct {
		name string
		open func(t *testing.T) book
	}{"postgres", func(t *testing.T) book { return openPostgres(t) }})
	return m.Run()
}

// pgBook posts each transfer in a transaction of its own, the way a
// caller with nothing else to store would.
type pgBook struct {
	pool *pgxpool.Pool
	ledger.Reader
}

func openPostgres(t *testing.T) *pgBook {
	t.Helper()
	pool := server.Database(t, migrations.Apply)
	return &pgBook{pool: pool, Reader: ledger.NewReader(pool)}
}

func (b *pgBook) Post(ctx context.Context, tr ledger.Transfer) (posted bool, err error) {
	err = pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		posted, err = ledger.New(tx).Post(ctx, tr)
		return err
	})
	return posted && err == nil, err
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// together runs n functions at the same moment and returns their errors.
func together(n int, f func(i int) error) []error {
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs[i] = f(i)
		}()
	}
	close(start)
	wg.Wait()
	return errs
}

func TestATransferIsPartOfTheCallersTransaction(t *testing.T) {
	b := openPostgres(t)
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if posted, err := ledger.New(tx).Post(ctx, deposit(pid(1), 1000)); err != nil || !posted {
		t.Fatalf("posted=%v, err=%v", posted, err)
	}
	// Inside the transaction the money is there; outside, not yet.
	inside, err := ledger.New(tx).Balances(ctx, "acc-1")
	if err != nil || len(inside) != 1 || inside[0].AvailableMinor != 1000 {
		t.Fatalf("inside the transaction: %+v, %v", inside, err)
	}
	if outside, _ := b.Balances(ctx, "acc-1"); len(outside) != 0 {
		t.Fatalf("outside the transaction: %+v", outside)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if after, _ := b.Balances(ctx, "acc-1"); len(after) != 0 {
		t.Fatalf("after the rollback: %+v", after)
	}
	var accounts, transfers int
	if err := b.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM ledger.account), (SELECT count(*) FROM ledger.transfer)`).Scan(&accounts, &transfers); err != nil {
		t.Fatal(err)
	}
	if accounts != 0 || transfers != 0 {
		t.Errorf("the rollback left %d accounts and %d transfers", accounts, transfers)
	}
}

func TestTwentyHoldsAtOnceAgainstFundsForFive(t *testing.T) {
	b := openPostgres(t)
	mustPost(t, b, deposit(pid(0), 500))

	errs := together(20, func(i int) error {
		_, err := b.Post(ctx, hold(pid(i+1), 100))
		return err
	})
	held := 0
	for _, err := range errs {
		switch {
		case err == nil:
			held++
		case !errors.Is(err, ledger.ErrInsufficientFunds):
			t.Errorf("a hold failed with %v", err)
		}
	}
	if held != 5 {
		t.Errorf("%d holds were placed, want 5", held)
	}
	wantBalance(t, b, 0, 500)
}

func TestTheSameTransferAtOnceMovesMoneyOnce(t *testing.T) {
	b := openPostgres(t)
	var mu sync.Mutex
	posted := 0
	// The accounts do not exist yet, so this also races their creation.
	errs := together(16, func(int) error {
		ok, err := b.Post(ctx, deposit(pid(1), 1000))
		if ok {
			mu.Lock()
			posted++
			mu.Unlock()
		}
		return err
	})
	for _, err := range errs {
		if err != nil {
			t.Errorf("a copy of the transfer failed with %v", err)
		}
	}
	if posted != 1 {
		t.Errorf("%d copies say they moved the money, want 1", posted)
	}
	wantBalance(t, b, 1000, 0)
}

func TestSettleAndReleaseAtOnceEndTheHoldOneWay(t *testing.T) {
	b := openPostgres(t)
	mustPost(t, b, deposit(pid(0), 4000))
	const holds = 20
	for i := 1; i <= holds; i++ {
		mustPost(t, b, hold(pid(i), 100))
	}
	// For every hold a settlement and a release start together.
	errs := together(2*holds, func(i int) error {
		payment := pid(i/2 + 1)
		var err error
		if i%2 == 0 {
			_, err = b.Post(ctx, settle(payment, 100))
		} else {
			_, err = b.Post(ctx, release(payment, 100))
		}
		return err
	})
	settled, released := 0, 0
	for i := 0; i < len(errs); i += 2 {
		settleErr, releaseErr := errs[i], errs[i+1]
		switch {
		case settleErr == nil && errors.Is(releaseErr, ledger.ErrHoldNotOpen):
			settled++
		case releaseErr == nil && errors.Is(settleErr, ledger.ErrHoldNotOpen):
			released++
		default:
			t.Errorf("hold %d: settle said %v, release said %v", i/2+1, settleErr, releaseErr)
		}
	}
	if settled+released != holds {
		t.Fatalf("%d settled and %d released, want %d in all", settled, released, holds)
	}
	wantBalance(t, b, int64(4000-holds*100+released*100), 0)
}

// Transfers between the same two accounts in opposite directions: holds
// move available -> held, releases move held -> available. If they locked
// the rows in the order of the transfer, pairs of them would deadlock.
func TestOppositeTransfersBetweenTheSameAccountsDoNotDeadlock(t *testing.T) {
	b := openPostgres(t)
	const pairs = 40
	mustPost(t, b, deposit(pid(0), int64(2*pairs*10)))
	for i := 1; i <= pairs; i++ {
		mustPost(t, b, hold(pid(i), 10))
	}
	// PostgreSQL looks for a deadlock after deadlock_timeout (1s) and
	// then ends one of the two with SQLSTATE 40P01.
	done := make(chan []error, 1)
	go func() {
		done <- together(2*pairs, func(i int) error {
			var err error
			if i%2 == 0 {
				_, err = b.Post(ctx, release(pid(i/2+1), 10)) // held -> available
			} else {
				_, err = b.Post(ctx, hold(pid(pairs+i/2+1), 10)) // available -> held
			}
			return err
		})
	}()
	select {
	case errs := <-done:
		for i, err := range errs {
			if err != nil {
				t.Errorf("transfer %d failed with %v (SQLSTATE %q)", i, err, sqlState(err))
			}
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the transfers are stuck")
	}
	wantBalance(t, b, int64(2*pairs*10-pairs*10), int64(pairs*10))
}

// Deposits and withdrawal settlements of one client meet in the provider's
// clearing account from opposite sides, and both create accounts.
func TestDepositsAndSettlementsAtOnceDoNotDeadlock(t *testing.T) {
	b := openPostgres(t)
	const n = 30
	mustPost(t, b, deposit(pid(0), int64(n*10)))
	for i := 1; i <= n; i++ {
		mustPost(t, b, hold(pid(i), 10))
	}
	errs := together(2*n, func(i int) error {
		var err error
		if i%2 == 0 {
			_, err = b.Post(ctx, settle(pid(i/2+1), 10)) // held -> clearing
		} else {
			_, err = b.Post(ctx, deposit(pid(n+i/2+1), 10)) // clearing -> available
		}
		return err
	})
	for i, err := range errs {
		if err != nil {
			t.Errorf("transfer %d failed with %v (SQLSTATE %q)", i, err, sqlState(err))
		}
	}
	wantBalance(t, b, int64(n*10), 0)
}

// The constraints are the last line: they hold even against SQL that
// does not go through this package.
func TestTheSchemaRefusesWhatTheCodeNeverDoes(t *testing.T) {
	b := openPostgres(t)
	mustPost(t, b, deposit(pid(1), 1000))
	mustPost(t, b, hold(pid(2), 300))
	mustPost(t, b, settle(pid(2), 300))

	var available, held, clearing int64
	err := b.pool.QueryRow(ctx, `
		SELECT (SELECT id FROM ledger.account WHERE kind = 'available'),
		       (SELECT id FROM ledger.account WHERE kind = 'held'),
		       (SELECT id FROM ledger.account WHERE kind = 'clearing')`).Scan(&available, &held, &clearing)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		sql   string
		args  []any
		state string
	}{
		{"a second transfer of a kind for a payment",
			`INSERT INTO ledger.transfer (payment_id, kind, from_account, to_account, amount_minor, currency) VALUES ($1, 'DEPOSIT_SETTLE', $2, $3, 1, 'EUR')`,
			[]any{pid(1), clearing, available}, "23505"},
		{"a release after a settlement",
			`INSERT INTO ledger.transfer (payment_id, kind, from_account, to_account, amount_minor, currency) VALUES ($1, 'WITHDRAWAL_RELEASE', $2, $3, 300, 'EUR')`,
			[]any{pid(2), held, available}, "23505"},
		{"a client balance below zero",
			`UPDATE ledger.account SET balance_minor = -1 WHERE id = $1`, []any{available}, "23514"},
		{"a held balance below zero",
			`UPDATE ledger.account SET balance_minor = balance_minor - 1 WHERE id = $1`, []any{held}, "23514"},
		{"a transfer of nothing",
			`INSERT INTO ledger.transfer (payment_id, kind, from_account, to_account, amount_minor, currency) VALUES ($1, 'DEPOSIT_SETTLE', $2, $3, 0, 'EUR')`,
			[]any{pid(3), clearing, available}, "23514"},
		{"a transfer of an unknown kind",
			`INSERT INTO ledger.transfer (payment_id, kind, from_account, to_account, amount_minor, currency) VALUES ($1, 'REFUND', $2, $3, 1, 'EUR')`,
			[]any{pid(3), clearing, available}, "23514"},
		{"a transfer from an account to itself",
			`INSERT INTO ledger.transfer (payment_id, kind, from_account, to_account, amount_minor, currency) VALUES ($1, 'DEPOSIT_SETTLE', $2, $2, 1, 'EUR')`,
			[]any{pid(3), available}, "23514"},
		{"a transfer to an account that does not exist",
			`INSERT INTO ledger.transfer (payment_id, kind, from_account, to_account, amount_minor, currency) VALUES ($1, 'DEPOSIT_SETTLE', $2, 999999, 1, 'EUR')`,
			[]any{pid(3), clearing}, "23503"},
		{"a second account of one kind for a client",
			`INSERT INTO ledger.account (owner_type, owner_id, kind, currency) VALUES ('CLIENT', 'acc-1', 'available', 'EUR')`, nil, "23505"},
		{"a clearing account for a client",
			`INSERT INTO ledger.account (owner_type, owner_id, kind, currency) VALUES ('CLIENT', 'acc-9', 'clearing', 'EUR')`, nil, "23514"},
		{"an available account for a provider",
			`INSERT INTO ledger.account (owner_type, owner_id, kind, currency) VALUES ('PROVIDER', 'alpha', 'available', 'EUR')`, nil, "23514"},
		{"an account in no currency",
			`INSERT INTO ledger.account (owner_type, owner_id, kind, currency) VALUES ('CLIENT', 'acc-9', 'available', 'eur')`, nil, "23514"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := b.pool.Exec(ctx, tt.sql, tt.args...)
			if got := sqlState(err); got != tt.state {
				t.Errorf("got SQLSTATE %q (%v), want %s", got, err, tt.state)
			}
		})
	}
	// A provider's clearing account, unlike a client's, may be negative.
	var balance int64
	if err := b.pool.QueryRow(ctx, `SELECT balance_minor FROM ledger.account WHERE id = $1`, clearing).Scan(&balance); err != nil || balance != -700 {
		t.Errorf("the clearing account is at %d (%v), want -700", balance, err)
	}
	wantBalance(t, b, 700, 0)
}
