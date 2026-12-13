//go:build integration

package app_test

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// The benchmarks run the two use cases that carry the load of the
// service against PostgreSQL: taking a payment in, and applying the
// provider's event that settles it. They measure the code and its
// statements, not a disk: the test database lives in memory and does not
// wait for its log. Run them with a fixed count, for example
//
//	go test -tags=integration -run '^$' -bench . -benchtime 2000x ./payd/internal/app/
//
// because the second one prepares one payment per iteration first.

// benchAccounts is how many customer accounts the payments are spread
// over, so that no single customer's balance row is what the parallel
// runs queue on. The provider's account is one row for all of them: that
// queue is real and stays in the measurement.
const benchAccounts = 512

var benchKeys atomic.Int64

func depositRequest() app.CreateRequest {
	n := benchKeys.Add(1)
	return app.CreateRequest{
		IdempotencyKey:  fmt.Sprintf("bench-%d", n),
		AccountID:       fmt.Sprintf("acc_bench_%d", n%benchAccounts),
		Direction:       domain.Deposit,
		AmountMinor:     1000 + n%9000,
		Currency:        "EUR",
		Method:          domain.Card,
		InstrumentToken: "tok_ok_0123456789",
	}
}

// BenchmarkCreateDeposit is POST /v1/payments without the HTTP: one
// transaction that stores the payment, its first history line and its
// first event.
func BenchmarkCreateDeposit(b *testing.B) {
	b.Run("serial", func(b *testing.B) {
		f := newFixture(b, newPostgresEnv(b))
		b.ResetTimer()
		for range b.N {
			if _, err := f.svc.CreatePayment(ctx, depositRequest()); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("parallel", func(b *testing.B) {
		f := newFixture(b, newPostgresEnv(b))
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := f.svc.CreatePayment(ctx, depositRequest()); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}

// BenchmarkApplyProviderEvent is one record of psp.events.v1 through the
// use case: the inbox row, the attempt and the payment moved to their
// end, the settlement posted to the ledger and the payment's event put
// in the outbox, all in one transaction.
func BenchmarkApplyProviderEvent(b *testing.B) {
	b.Run("serial", func(b *testing.B) {
		f := newFixture(b, newPostgresEnv(b))
		events := acceptedDeposits(b, f, b.N)
		b.ResetTimer()
		for _, e := range events {
			applyOnce(b, f, e)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		f := newFixture(b, newPostgresEnv(b))
		events := acceptedDeposits(b, f, b.N)
		var next atomic.Int64
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				applyOnce(b, f, events[next.Add(1)-1])
			}
		})
	})
}

func applyOnce(b *testing.B, f *fixture, e app.ProviderEvent) {
	result, err := f.svc.ApplyProviderEvent(ctx, e)
	if err != nil {
		b.Error(err)
		return
	}
	if result.Outcome != app.EventApplied {
		b.Errorf("event %s was %s, want %s", e.EventID, result.Outcome, app.EventApplied)
	}
}

// acceptedDeposits prepares n deposits that a provider has accepted and
// returns the success event of each. This is not part of the measurement.
func acceptedDeposits(b *testing.B, f *fixture, n int) []app.ProviderEvent {
	b.Helper()
	payments := make([]domain.Payment, n)
	work := make(chan int)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range work {
				result, err := f.svc.CreatePayment(ctx, depositRequest())
				if err != nil {
					b.Error(err)
					continue
				}
				payments[i] = result.Payment
				// One step takes one due payment, this one or another
				// worker's, so n steps in all send all n to the provider.
				if _, err := f.svc.AdvancePayment(ctx); err != nil {
					b.Error(err)
				}
			}
		})
	}
	for i := range n {
		work <- i
	}
	close(work)
	wg.Wait()
	// Whatever a step above did not reach.
	for {
		out, err := f.svc.AdvancePayment(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if !out.Claimed {
			break
		}
	}
	if b.Failed() {
		b.FailNow()
	}

	events := make([]app.ProviderEvent, n)
	for i, p := range payments {
		details, err := f.svc.GetPayment(ctx, p.ID)
		if err != nil {
			b.Fatal(err)
		}
		attempt, ok := domain.LiveAttempt(details.Attempts)
		if !ok || attempt.ProviderRef == "" {
			b.Fatalf("payment %s was not accepted by a provider: it is %s", p.ID, details.Payment.State)
		}
		events[i] = app.ProviderEvent{
			EventID:     fmt.Sprintf("%s:evt_bench_%s", attempt.Provider, attempt.ID),
			Provider:    attempt.Provider,
			AttemptID:   attempt.ID,
			PaymentID:   p.ID,
			ProviderRef: attempt.ProviderRef,
			Status:      "SUCCEEDED",
			AmountMinor: p.AmountMinor,
			Currency:    p.Currency,
		}
	}
	return events
}
