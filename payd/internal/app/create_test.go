package app_test

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

func TestCreateStoresThePaymentAndCallsNobody(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		req := f.request(domain.Deposit, "acc_1", 25000)
		result, err := f.svc.CreatePayment(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		p := result.Payment
		if result.Replayed || p.State != domain.PaymentCreated || p.AmountMinor != 25000 || p.AccountID != "acc_1" {
			t.Fatalf("created: %+v", result)
		}
		if _, ok := domain.NormaliseUUID(p.ID); !ok {
			t.Errorf("the payment id %q is not a UUID", p.ID)
		}
		if got := p.Deadline.Sub(p.CreatedAt); got != testPolicy().PaymentDeadline {
			t.Errorf("the deadline is %v after creation, want %v", got, testPolicy().PaymentDeadline)
		}

		d := f.get(p.ID)
		if got := historyTypes(d); !slices.Equal(got, []string{"payment.created"}) {
			t.Errorf("history %v", got)
		}
		if len(d.Attempts) != 0 || len(f.gateway.Requests()) != 0 || f.risk.calls.Load() != 0 {
			t.Errorf("creating a payment already did something: %d attempts, %d provider calls, %d risk checks",
				len(d.Attempts), len(f.gateway.Requests()), f.risk.calls.Load())
		}
		// A deposit moves no money until the provider confirms it.
		f.wantTransfers(p.ID)
		if got := f.publishedFor(p.ID); !slices.Equal(got, []string{"1 payment.created"}) {
			t.Errorf("published %v", got)
		}
		if f.metrics.Count("payment", "DEPOSIT", "CREATED") != 1 {
			t.Error("the new payment was not counted")
		}
	})
}

func TestCreateWithTheSameKeyReturnsTheStoredPayment(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		req := f.request(domain.Deposit, "acc_1", 25000)
		first, err := f.svc.CreatePayment(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		again, err := f.svc.CreatePayment(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if !again.Replayed || again.Payment != first.Payment {
			t.Errorf("the repeat returned %+v, want the stored payment %+v", again, first.Payment)
		}

		// Later the repeat shows the payment as it is now.
		f.drain()
		later, err := f.svc.CreatePayment(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if !later.Replayed || later.Payment.ID != first.Payment.ID || later.Payment.State != domain.PaymentProcessing {
			t.Errorf("the later repeat returned %+v", later)
		}
		if n := len(f.env.paymentIDs()); n != 1 {
			t.Errorf("%d payments are stored, want 1", n)
		}
		if n := f.metrics.Count("payment", "DEPOSIT", "CREATED"); n != 1 {
			t.Errorf("the payment was counted %d times", n)
		}
	})
}

func TestCreateWithTheSameKeyAndOtherDataIsAConflict(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 100000)
		req := f.request(domain.Deposit, "acc_1", 25000)
		if _, err := f.svc.CreatePayment(ctx, req); err != nil {
			t.Fatal(err)
		}
		changes := map[string]func(*app.CreateRequest){
			"account":    func(r *app.CreateRequest) { r.AccountID = "acc_2" },
			"direction":  func(r *app.CreateRequest) { r.Direction = domain.Withdrawal },
			"amount":     func(r *app.CreateRequest) { r.AmountMinor++ },
			"currency":   func(r *app.CreateRequest) { r.Currency = "USD" },
			"method":     func(r *app.CreateRequest) { r.Method = domain.BankTransfer },
			"instrument": func(r *app.CreateRequest) { r.InstrumentToken += "x" },
		}
		before := len(f.env.paymentIDs())
		for name, change := range changes {
			other := req
			change(&other)
			if _, err := f.svc.CreatePayment(ctx, other); !errors.Is(err, app.ErrIdempotencyConflict) {
				t.Errorf("another %s under the same key: got %v, want a conflict", name, err)
			}
		}
		if after := len(f.env.paymentIDs()); after != before {
			t.Errorf("a conflicting request stored something: %d payments, were %d", after, before)
		}
		f.wantBalance("acc_1", 100000, 0)
	})
}

func TestFiftyCreatesAtOnceWithOneKeyMakeOnePayment(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		const copies = 50
		req := f.request(domain.Deposit, "acc_1", 25000)
		results := make([]app.CreateResult, copies)
		errs := make([]error, copies)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range copies {
			wg.Go(func() {
				<-start
				results[i], errs[i] = f.svc.CreatePayment(ctx, req)
			})
		}
		close(start)
		wg.Wait()

		created := 0
		for i := range copies {
			if errs[i] != nil {
				t.Fatalf("copy %d: %v", i, errs[i])
			}
			if results[i].Payment.ID != results[0].Payment.ID {
				t.Fatalf("copy %d got payment %s, copy 0 got %s", i, results[i].Payment.ID, results[0].Payment.ID)
			}
			if !results[i].Replayed {
				created++
			}
		}
		if created != 1 {
			t.Errorf("%d copies were told they created the payment, want 1", created)
		}
		if n := len(f.env.paymentIDs()); n != 1 {
			t.Errorf("%d payments are stored, want 1", n)
		}
		if got := f.publishedFor(results[0].Payment.ID); !slices.Equal(got, []string{"1 payment.created"}) {
			t.Errorf("published %v", got)
		}
	})
}

func TestWithdrawalHoldsTheFundsWithThePayment(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.wantBalance("acc_1", 10000, 20000)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD")
		if len(f.gateway.Requests()) != 1 { // the funding deposit's
			t.Errorf("creating a withdrawal called a provider")
		}
	})
}

func TestWithdrawalWithoutFundsStoresNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 10000)
		paymentsBefore := len(f.env.paymentIDs())
		accountsBefore, transfersBefore := f.env.ledger()

		req := f.request(domain.Withdrawal, "acc_1", 10001)
		if _, err := f.svc.CreatePayment(ctx, req); !errors.Is(err, app.ErrInsufficientFunds) {
			t.Fatalf("got %v, want insufficient funds", err)
		}
		// An account the ledger has never seen has no funds either.
		if _, err := f.svc.CreatePayment(ctx, f.request(domain.Withdrawal, "acc_unknown", 1)); !errors.Is(err, app.ErrInsufficientFunds) {
			t.Fatalf("unknown account: got %v, want insufficient funds", err)
		}

		accounts, transfers := f.env.ledger()
		if len(f.env.paymentIDs()) != paymentsBefore || !slices.Equal(accounts, accountsBefore) || !slices.Equal(transfers, transfersBefore) {
			t.Error("a refused withdrawal left something behind")
		}
		if _, err := f.svc.GetBalances(ctx, "acc_unknown"); !errors.Is(err, app.ErrNotFound) {
			t.Errorf("the refused withdrawal made the account known: %v", err)
		}
		f.wantBalance("acc_1", 10000, 0)

		// The key is not burnt: once the funds are there, the same
		// request goes through.
		f.fund("acc_1", 1)
		result, err := f.svc.CreatePayment(ctx, req)
		if err != nil || result.Replayed {
			t.Fatalf("the same request after funding: %+v, %v", result, err)
		}
		f.wantBalance("acc_1", 0, 10001)
	})
}

func TestTwentyWithdrawalsAtOnceAgainstFundsForFive(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		const each, covered, asked = 1000, 5, 20
		f.fund("acc_1", covered*each)

		requests := make([]app.CreateRequest, asked)
		for i := range requests {
			requests[i] = f.request(domain.Withdrawal, "acc_1", each)
		}
		errs := make([]error, asked)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range asked {
			wg.Go(func() {
				<-start
				_, errs[i] = f.svc.CreatePayment(ctx, requests[i])
			})
		}
		close(start)
		wg.Wait()

		accepted := 0
		for i, err := range errs {
			switch {
			case err == nil:
				accepted++
			case !errors.Is(err, app.ErrInsufficientFunds):
				t.Fatalf("withdrawal %d: %v", i, err)
			}
		}
		if accepted != covered {
			t.Errorf("%d withdrawals were accepted, the funds cover %d", accepted, covered)
		}
		f.wantBalance("acc_1", 0, covered*each)
		f.wantLedgerSound()
		if n := len(f.env.paymentIDs()); n != 1+covered {
			t.Errorf("%d payments are stored, want %d", n, 1+covered)
		}
	})
}

func TestCreateWithoutARouteStoresNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 5000)
		req := f.request(domain.Withdrawal, "acc_1", 1000)
		req.Method, req.Currency = domain.EWallet, "EUR" // no such route in the test table
		before := len(f.env.paymentIDs())
		if _, err := f.svc.CreatePayment(ctx, req); !errors.Is(err, app.ErrNoRoute) {
			t.Fatalf("got %v, want no route", err)
		}
		if len(f.env.paymentIDs()) != before {
			t.Error("a payment without a route was stored")
		}
		f.wantBalance("acc_1", 5000, 0)
	})
}

func TestCreateRefusesInvalidInputBeforeItTouchesTheStore(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		// The next transaction would fail: validation must not get that far.
		f.store.CrashTransaction(1)
		tests := map[string]func(*app.CreateRequest){
			"Idempotency-Key":  func(r *app.CreateRequest) { r.IdempotencyKey = "" },
			"account_id":       func(r *app.CreateRequest) { r.AccountID = "no spaces" },
			"direction":        func(r *app.CreateRequest) { r.Direction = "REFUND" },
			"amount_minor":     func(r *app.CreateRequest) { r.AmountMinor = 0 },
			"currency":         func(r *app.CreateRequest) { r.Currency = "eur" },
			"method":           func(r *app.CreateRequest) { r.Method = "CASH" },
			"instrument_token": func(r *app.CreateRequest) { r.InstrumentToken = "short" },
		}
		for field, change := range tests {
			req := f.request(domain.Deposit, "acc_1", 100)
			change(&req)
			var verr *domain.ValidationError
			if _, err := f.svc.CreatePayment(ctx, req); !errors.As(err, &verr) || verr.Field != field {
				t.Errorf("%s: got %v, want a validation error about it", field, err)
			}
		}
		long := f.request(domain.Deposit, "acc_1", 100)
		long.IdempotencyKey = strings.Repeat("k", 129)
		var verr *domain.ValidationError
		if _, err := f.svc.CreatePayment(ctx, long); !errors.As(err, &verr) || verr.Field != "Idempotency-Key" {
			t.Errorf("a key of 129 characters: got %v", err)
		}
		if n := len(f.env.paymentIDs()); n != 0 {
			t.Errorf("%d payments were stored", n)
		}
	})
}

func TestACrashBeforeTheCommitOfCreateLeavesNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 5000)
		req := f.request(domain.Withdrawal, "acc_1", 2000)

		f.store.CrashTransaction(1)
		if _, err := f.svc.CreatePayment(ctx, req); !errors.Is(err, apptest.ErrCrash) {
			t.Fatalf("got %v, want the crash", err)
		}
		f.wantBalance("acc_1", 5000, 0)
		if f.metrics.Count("payment", "WITHDRAWAL", "CREATED") != 0 {
			t.Error("a payment that was rolled back was counted")
		}

		// The client repeats the request: now it is stored, once.
		result, err := f.svc.CreatePayment(ctx, req)
		if err != nil || result.Replayed {
			t.Fatalf("after the crash: %+v, %v", result, err)
		}
		f.wantBalance("acc_1", 3000, 2000)
		f.wantTransfers(result.Payment.ID, "WITHDRAWAL_HOLD")
	})
}

func TestReads(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 100)

		// The id is found in either case of its letters.
		if d, err := f.svc.GetPayment(ctx, strings.ToUpper(p.ID)); err != nil || d.Payment.ID != p.ID {
			t.Errorf("upper-case id: %v, %v", d.Payment.ID, err)
		}
		for _, id := range []string{"", "nope", "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11", p.ID + "0"} {
			if _, err := f.svc.GetPayment(ctx, id); !errors.Is(err, app.ErrNotFound) {
				t.Errorf("payment %q: got %v, want not found", id, err)
			}
		}
		// A deposit that is not settled has not made the account known yet.
		for _, account := range []string{"acc_1", "acc_never", "not an account", ""} {
			if _, err := f.svc.GetBalances(ctx, account); !errors.Is(err, app.ErrNotFound) {
				t.Errorf("balances of %q: got %v, want not found", account, err)
			}
		}

		f.fund("acc_2", 700)
		balances, err := f.svc.GetBalances(ctx, "acc_2")
		if err != nil || len(balances) != 1 || balances[0].Currency != "EUR" || balances[0].AvailableMinor != 700 || balances[0].HeldMinor != 0 {
			t.Errorf("balances of acc_2: %+v, %v", balances, err)
		}
	})
}
