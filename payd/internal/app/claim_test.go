package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// afterFirstTx runs a hook once, right after the first transaction of the
// store has ended. For a worker that is the moment between its claim and
// its first call.
type afterFirstTx struct {
	app.PaymentStore
	hook func()
}

func (s *afterFirstTx) InTx(ctx context.Context, fn func(tx app.Tx) error) error {
	err := s.PaymentStore.InTx(ctx, fn)
	if hook := s.hook; hook != nil {
		s.hook = nil
		hook()
	}
	return err
}

// A worker claims a payment and then stands still for longer than its
// claim: a long pause of the process, a machine that was frozen. Another
// worker takes the payment over and, because alpha is down, moves it to
// bravo. When the first worker wakes up, alpha is back. Its call would
// make alpha take a payment that bravo already has.
func TestAWorkerThatStalledPastItsClaimMakesNoCall(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		alphaUp := false
		alphaTook, bravoTook := 0, 0
		f.gateway.InitiateFunc = func(r app.InitiateRequest) (app.InitiateAnswer, error) {
			switch {
			case r.Provider == "alpha" && !alphaUp:
				return app.InitiateAnswer{}, app.ErrProviderUnavailable
			case r.Provider == "alpha":
				alphaTook++
			default:
				bravoTook++
			}
			return app.InitiateAnswer{Accepted: true}, nil
		}
		// alpha tells the truth about what it has.
		f.gateway.StatusFunc = func(r app.StatusRequest) (app.StatusAnswer, error) {
			if r.Provider == "alpha" && alphaTook == 0 {
				return app.StatusAnswer{Status: domain.StatusNotFound}, nil
			}
			return app.StatusAnswer{Status: domain.StatusPending}, nil
		}
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		f.wantAttempts(p.ID, "alpha INITIATING") // one try, the next is scheduled
		f.env.pass(testPolicy().InitiateBackoffMax)

		clock := apptest.NewClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
		stalled := f.service(func(c *app.Config) {
			c.Clock = clock
			c.Store = &afterFirstTx{PaymentStore: f.env.store, hook: func() {
				// The worker has its claim and stands still.
				clock.Advance(claimTTL + time.Second)
				f.env.pass(claimTTL + time.Second)
				// Meanwhile the others carry the payment on. They see
				// that a call was counted and never answered, so they
				// ask alpha first, and alpha, truthfully, knows nothing
				// for as long as anyone is willing to wait.
				for range 2 * testPolicy().MaxInitiateTries {
					f.drain()
					f.env.pass(testPolicy().NotFoundAfter)
				}
				f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
				alphaUp = true
			}}
		})

		advance, err := stalled.AdvancePayment(ctx)
		if !errors.Is(err, app.ErrClaimExpiring) {
			t.Fatalf("the stalled worker returned %v, want %v", err, app.ErrClaimExpiring)
		}
		if advance.Calls != 0 {
			t.Errorf("the stalled worker made %d calls", advance.Calls)
		}
		if alphaTook != 0 || bravoTook != 1 {
			t.Fatalf("alpha took the payment %d times and bravo %d times; want bravo alone, once\n%s",
				alphaTook, bravoTook, historyText(f.get(p.ID)))
		}
		f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
	})
}

// The check is made with what is left of the claim, not with whether it
// is over: a call started with less than its own time limit left could
// still be running when the next owner calls.
func TestACallNeedsItsFullTimeLeftOfTheClaim(t *testing.T) {
	const callTimeout = 10 * time.Second
	tests := []struct {
		name    string
		stall   time.Duration
		wantErr error
	}{
		{"just enough left", claimTTL - callTimeout, nil},
		{"a moment too little", claimTTL - callTimeout + time.Millisecond, app.ErrClaimExpiring},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, newMemoryEnv(t))
			p := f.create(domain.Deposit, "acc_1", 25000)
			clock := apptest.NewClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
			slow := f.service(func(c *app.Config) {
				c.Clock, c.CallTimeout = clock, callTimeout
				c.Store = &afterFirstTx{PaymentStore: f.env.store, hook: func() { clock.Advance(tt.stall) }}
			})
			advance, err := slow.AdvancePayment(ctx)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				if advance.Calls != 0 || f.risk.calls.Load() != 0 {
					t.Errorf("a call was made with too little of the claim left")
				}
				// Nothing was lost: once the claim has run out, the
				// payment is taken up again.
				f.env.pass(claimTTL + time.Second)
				f.drain()
			}
			f.wantAttempts(p.ID, "alpha ACCEPTED")
		})
	}
}

// Storing an answer renews the claim, so a payment that needs several
// calls, each of them slow, is not given up half way.
func TestStoringAnAnswerRenewsTheClaim(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		clock := apptest.NewClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
		f.gateway.ScriptInitiate("alpha", apptest.DeclinedRetryable("unsupported_instrument"))
		// Every call, with the storing of its answer, takes half the claim.
		f.gateway.BeforeInitiate = func(app.InitiateRequest) { clock.Advance(claimTTL / 2) }
		worker := f.service(func(c *app.Config) { c.Clock = clock })

		p := f.create(domain.Deposit, "acc_1", 25000)
		if _, err := worker.AdvancePayment(ctx); err != nil {
			t.Fatalf("advance: %v", err)
		}
		f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
	})
}

// After the stop signal a worker finishes the call it is in and stores
// the answer. It does not start the next call of the chain: that one
// might not finish before the shutdown ends. The claim is released, so
// the payment is not left waiting for it to run out.
func TestAfterTheStopSignalNoFurtherCallIsStarted(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		stop := make(chan struct{})
		f.gateway.ScriptInitiate("alpha", apptest.DeclinedRetryable("unsupported_instrument"))
		// The signal comes while the call to alpha is on its way.
		f.gateway.BeforeInitiate = func(app.InitiateRequest) { close(stop) }
		stopping := f.service(func(c *app.Config) { c.Stop = stop })

		p := f.create(domain.Deposit, "acc_1", 25000)
		advance, err := stopping.AdvancePayment(ctx)
		if err != nil {
			t.Fatalf("advance: %v", err)
		}
		// The risk check and the call to alpha; its answer is stored and
		// bravo is chosen, but not called.
		if advance.Calls != 2 {
			t.Errorf("%d calls were made, want 2", advance.Calls)
		}
		attempts := f.wantAttempts(p.ID, "alpha FAILED", "bravo INITIATING")
		if calls := f.gateway.InitiateCalls(attempts[1].ID); calls != 0 {
			t.Fatalf("bravo was called %d times after the stop signal", calls)
		}

		// The claim was released: whoever runs next carries on at once,
		// with no wait for the claim to run out.
		f.gateway.BeforeInitiate = nil
		f.drain()
		f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
	})
}
