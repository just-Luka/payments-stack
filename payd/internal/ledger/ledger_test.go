package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// The rules below are tested against every ledger in books: always the
// one in memory, and with the build tag "integration" also PostgreSQL.
// The model and the real thing so cannot drift apart unnoticed.

// book is a ledger a test can post to. Each Post is its own transaction.
type book interface {
	ledger.Ledger
}

var books = []struct {
	name string
	open func(t *testing.T) book
}{
	{"memory", func(*testing.T) book { return ledger.NewMemory() }},
}

func everyBook(t *testing.T, rule func(t *testing.T, b book)) {
	t.Helper()
	for _, kind := range books {
		t.Run(kind.name, func(t *testing.T) { rule(t, kind.open(t)) })
	}
}

var ctx = context.Background()

func deposit(payment string, amount int64) ledger.Transfer {
	return ledger.Transfer{PaymentID: payment, Kind: ledger.DepositSettle, ClientID: "acc-1", Provider: "alpha", AmountMinor: amount, Currency: "EUR"}
}

func hold(payment string, amount int64) ledger.Transfer {
	return ledger.Transfer{PaymentID: payment, Kind: ledger.WithdrawalHold, ClientID: "acc-1", AmountMinor: amount, Currency: "EUR"}
}

func settle(payment string, amount int64) ledger.Transfer {
	return ledger.Transfer{PaymentID: payment, Kind: ledger.WithdrawalSettle, ClientID: "acc-1", Provider: "alpha", AmountMinor: amount, Currency: "EUR"}
}

func release(payment string, amount int64) ledger.Transfer {
	return ledger.Transfer{PaymentID: payment, Kind: ledger.WithdrawalRelease, ClientID: "acc-1", AmountMinor: amount, Currency: "EUR"}
}

// Payment ids are UUIDs in the database.
func pid(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

func mustPost(t *testing.T, b book, tr ledger.Transfer) {
	t.Helper()
	posted, err := b.Post(ctx, tr)
	if err != nil || !posted {
		t.Fatalf("post %s of %d for %s: posted=%v, err=%v", tr.Kind, tr.AmountMinor, tr.PaymentID, posted, err)
	}
}

// wantRefused posts a transfer that must be refused with the given error
// and must change nothing.
func wantRefused(t *testing.T, b book, tr ledger.Transfer, want error) {
	t.Helper()
	before := snapshot(t, b)
	posted, err := b.Post(ctx, tr)
	if posted || !errors.Is(err, want) {
		t.Fatalf("post %s of %d for %s: posted=%v, err=%v; want the error %q", tr.Kind, tr.AmountMinor, tr.PaymentID, posted, err, want)
	}
	if after := snapshot(t, b); after != before {
		t.Fatalf("a refused transfer changed the ledger:\nbefore %s\nafter  %s", before, after)
	}
}

// wantRepeat posts a transfer that is there already.
func wantRepeat(t *testing.T, b book, tr ledger.Transfer) {
	t.Helper()
	before := snapshot(t, b)
	posted, err := b.Post(ctx, tr)
	if posted || err != nil {
		t.Fatalf("the repeat of %s for %s: posted=%v, err=%v; want false and no error", tr.Kind, tr.PaymentID, posted, err)
	}
	if after := snapshot(t, b); after != before {
		t.Fatalf("a repeated transfer changed the ledger:\nbefore %s\nafter  %s", before, after)
	}
}

// snapshot is the balances of acc-1 and the totals, as text.
func snapshot(t *testing.T, b book) string {
	t.Helper()
	balances, err := b.Balances(ctx, "acc-1")
	if err != nil {
		t.Fatal(err)
	}
	totals, err := b.Totals(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%+v %+v", balances, totals)
}

func wantBalance(t *testing.T, b book, available, held int64) {
	t.Helper()
	balances, err := b.Balances(ctx, "acc-1")
	if err != nil {
		t.Fatal(err)
	}
	want := []ledger.Balance{{Currency: "EUR", AvailableMinor: available, HeldMinor: held}}
	if !slices.Equal(balances, want) {
		t.Fatalf("acc-1 has %+v, want %+v", balances, want)
	}
	wantZeroSum(t, b)
}

func wantZeroSum(t *testing.T, b book) {
	t.Helper()
	totals, err := b.Totals(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, total := range totals {
		if total.SumMinor != 0 {
			t.Fatalf("the balances in %s sum to %d", total.Currency, total.SumMinor)
		}
	}
}

func TestADepositIsCreditedOnce(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		mustPost(t, b, deposit(pid(1), 1250))
		wantBalance(t, b, 1250, 0)

		wantRepeat(t, b, deposit(pid(1), 1250))
		wantRepeat(t, b, deposit(pid(1), 1250))
		wantBalance(t, b, 1250, 0)

		// Another payment of the same amount is another transfer.
		mustPost(t, b, deposit(pid(2), 1250))
		wantBalance(t, b, 2500, 0)
	})
}

func TestTheSameKindWithOtherDataIsRefused(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		mustPost(t, b, deposit(pid(1), 1250))

		wantRefused(t, b, deposit(pid(1), 1251), ledger.ErrTransferMismatch)

		otherProvider := deposit(pid(1), 1250)
		otherProvider.Provider = "bravo"
		wantRefused(t, b, otherProvider, ledger.ErrTransferMismatch)

		otherClient := deposit(pid(1), 1250)
		otherClient.ClientID = "acc-2"
		wantRefused(t, b, otherClient, ledger.ErrTransferMismatch)

		otherCurrency := deposit(pid(1), 1250)
		otherCurrency.Currency = "USD"
		wantRefused(t, b, otherCurrency, ledger.ErrTransferMismatch)

		wantBalance(t, b, 1250, 0)
	})
}

func TestAHoldNeedsTheFunds(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		// An account nobody has paid into has nothing.
		wantRefused(t, b, hold(pid(1), 1), ledger.ErrInsufficientFunds)

		mustPost(t, b, deposit(pid(2), 1000))
		wantRefused(t, b, hold(pid(1), 1001), ledger.ErrInsufficientFunds)

		mustPost(t, b, hold(pid(1), 1000))
		wantBalance(t, b, 0, 1000)
		wantRepeat(t, b, hold(pid(1), 1000))

		// What is held cannot be held again.
		wantRefused(t, b, hold(pid(3), 1), ledger.ErrInsufficientFunds)
		wantBalance(t, b, 0, 1000)
	})
}

func TestAHoldIsSettledOrReleasedNeverBoth(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		mustPost(t, b, deposit(pid(1), 1000))

		mustPost(t, b, hold(pid(2), 300))
		mustPost(t, b, settle(pid(2), 300))
		wantBalance(t, b, 700, 0)
		wantRepeat(t, b, settle(pid(2), 300))
		wantRefused(t, b, release(pid(2), 300), ledger.ErrHoldNotOpen)

		mustPost(t, b, hold(pid(3), 300))
		mustPost(t, b, release(pid(3), 300))
		wantBalance(t, b, 700, 0)
		wantRepeat(t, b, release(pid(3), 300))
		wantRefused(t, b, settle(pid(3), 300), ledger.ErrHoldNotOpen)

		wantBalance(t, b, 700, 0)
	})
}

func TestOnlyThePaymentsOwnHoldCanLeaveTheHeldAccount(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		mustPost(t, b, deposit(pid(1), 1000))
		mustPost(t, b, hold(pid(2), 300))

		// The held account has 300, but not of these payments.
		wantRefused(t, b, settle(pid(3), 300), ledger.ErrHoldNotOpen)
		wantRefused(t, b, release(pid(3), 300), ledger.ErrHoldNotOpen)
		wantRefused(t, b, release(pid(1), 300), ledger.ErrHoldNotOpen)

		// Nor in another amount than was held.
		wantRefused(t, b, settle(pid(2), 299), ledger.ErrHoldNotOpen)
		wantRefused(t, b, release(pid(2), 301), ledger.ErrHoldNotOpen)

		// Nor into another client's hands.
		stranger := release(pid(2), 300)
		stranger.ClientID = "acc-2"
		wantRefused(t, b, stranger, ledger.ErrHoldNotOpen)

		wantBalance(t, b, 700, 300)
		mustPost(t, b, release(pid(2), 300))
		wantBalance(t, b, 1000, 0)
	})
}

func TestTransfersThatMakeNoSenseAreRefused(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		mustPost(t, b, deposit(pid(1), 1000))
		change := func(tr ledger.Transfer, f func(*ledger.Transfer)) ledger.Transfer { f(&tr); return tr }
		tests := map[string]ledger.Transfer{
			"amount zero":           deposit(pid(2), 0),
			"amount negative":       deposit(pid(2), -5),
			"hold negative":         hold(pid(2), -5),
			"no payment":            change(deposit(pid(2), 5), func(tr *ledger.Transfer) { tr.PaymentID = "" }),
			"no client":             change(deposit(pid(2), 5), func(tr *ledger.Transfer) { tr.ClientID = "" }),
			"no currency":           change(deposit(pid(2), 5), func(tr *ledger.Transfer) { tr.Currency = "" }),
			"unknown kind":          change(deposit(pid(2), 5), func(tr *ledger.Transfer) { tr.Kind = "REFUND" }),
			"deposit, no provider":  change(deposit(pid(2), 5), func(tr *ledger.Transfer) { tr.Provider = "" }),
			"settle, no provider":   change(settle(pid(2), 5), func(tr *ledger.Transfer) { tr.Provider = "" }),
			"kind in another case":  change(deposit(pid(2), 5), func(tr *ledger.Transfer) { tr.Kind = "deposit_settle" }),
			"amount at the minimum": deposit(pid(2), math.MinInt64),
		}
		for name, tr := range tests {
			t.Run(name, func(t *testing.T) { wantRefused(t, b, tr, ledger.ErrInvalidTransfer) })
		}
		wantBalance(t, b, 1000, 0)
	})
}

func TestABalanceBeyondInt64IsRefusedNotWrapped(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		mustPost(t, b, deposit(pid(1), math.MaxInt64))
		before := snapshot(t, b)

		// The store says it in its own words; what matters is that it
		// says no and that nothing moved.
		if posted, err := b.Post(ctx, deposit(pid(2), 1)); posted || err == nil {
			t.Fatalf("a deposit beyond int64: posted=%v, err=%v", posted, err)
		}
		if after := snapshot(t, b); after != before {
			t.Fatalf("the refused deposit changed the ledger:\nbefore %s\nafter  %s", before, after)
		}
		wantBalance(t, b, math.MaxInt64, 0)
	})
}

func TestBalancesArePerCurrencyAndPerClient(t *testing.T) {
	everyBook(t, func(t *testing.T, b book) {
		none, err := b.Balances(ctx, "acc-1")
		if err != nil || len(none) != 0 {
			t.Fatalf("an unknown client has %+v, %v", none, err)
		}

		usd := deposit(pid(1), 700)
		usd.Currency = "USD"
		mustPost(t, b, usd)
		mustPost(t, b, deposit(pid(2), 1000))
		mustPost(t, b, hold(pid(3), 400))
		other := deposit(pid(4), 55)
		other.ClientID = "acc-2"
		other.Provider = "bravo"
		mustPost(t, b, other)

		got, err := b.Balances(ctx, "acc-1")
		if err != nil {
			t.Fatal(err)
		}
		want := []ledger.Balance{
			{Currency: "EUR", AvailableMinor: 600, HeldMinor: 400},
			{Currency: "USD", AvailableMinor: 700, HeldMinor: 0},
		}
		if !slices.Equal(got, want) {
			t.Errorf("acc-1 has %+v, want %+v", got, want)
		}

		totals, err := b.Totals(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(totals, []ledger.Total{{Currency: "EUR"}, {Currency: "USD"}}) {
			t.Errorf("the totals are %+v, want zero for EUR and USD", totals)
		}
	})
}

func TestAccountsAreOrderedByOwnerThenKind(t *testing.T) {
	a := ledger.AccountRef{OwnerType: ledger.OwnerClient, OwnerID: "acc-1", Kind: ledger.AccountAvailable, Currency: "EUR"}
	refs := []ledger.AccountRef{
		{OwnerType: ledger.OwnerProvider, OwnerID: "alpha", Kind: ledger.AccountClearing, Currency: "EUR"},
		{OwnerType: ledger.OwnerClient, OwnerID: "acc-2", Kind: ledger.AccountAvailable, Currency: "EUR"},
		{OwnerType: ledger.OwnerClient, OwnerID: "acc-1", Kind: ledger.AccountHeld, Currency: "EUR"},
		{OwnerType: ledger.OwnerClient, OwnerID: "acc-1", Kind: ledger.AccountAvailable, Currency: "USD"},
	}
	for _, b := range refs {
		if !a.Less(b) || b.Less(a) {
			t.Errorf("%+v should come before %+v, and not the other way round", a, b)
		}
	}
	if a.Less(a) {
		t.Error("an account comes before itself")
	}
}

func TestMemoryCloneIsIndependent(t *testing.T) {
	m := ledger.NewMemory()
	mustPost(t, m, deposit(pid(1), 1000))
	saved := m.Clone()
	mustPost(t, m, hold(pid(2), 400))
	mustPost(t, saved, deposit(pid(3), 1))

	if got := m.Accounts()[1].BalanceMinor; got != 600 {
		t.Errorf("the original has %d available, want 600", got)
	}
	if got, transfers := saved.Accounts()[1].BalanceMinor, len(saved.Transfers()); got != 1001 || transfers != 2 {
		t.Errorf("the copy has %d available and %d transfers, want 1001 and 2", got, transfers)
	}
}
