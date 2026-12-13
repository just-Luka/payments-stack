package app_test

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

func TestDepositFromCreateToCompleted(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)

		// One claim does everything that needs no waiting: risk check,
		// route, attempt, Initiate.
		step := f.advance()
		if !step.Claimed || step.PaymentID != p.ID || step.Calls != 2 {
			t.Fatalf("first step: %+v, want this payment with 2 calls (risk check, initiate)", step)
		}
		f.wantState(p.ID, domain.PaymentProcessing)
		attempts := f.wantAttempts(p.ID, "alpha ACCEPTED")
		if want := "routes t1, CARD/EUR: alpha is choice 1 of 2"; attempts[0].RoutingReason != want {
			t.Errorf("routing reason %q, want %q", attempts[0].RoutingReason, want)
		}
		if attempts[0].ProviderRef == "" {
			t.Error("the provider's reference was not stored")
		}
		// Nothing is due now: the payment waits for the provider's event.
		if again := f.advance(); again.Claimed {
			t.Fatalf("a waiting payment was claimed: %+v", again)
		}
		requests := f.gateway.Requests()
		if len(requests) != 1 || requests[0].AttemptID != attempts[0].ID || requests[0].PaymentID != p.ID ||
			requests[0].Provider != "alpha" || requests[0].AmountMinor != 25000 || requests[0].Currency != "EUR" ||
			requests[0].Direction != domain.Deposit || requests[0].Method != domain.Card ||
			requests[0].InstrumentToken.Reveal() != "tok_ok_0123456789" {
			t.Fatalf("the gateway was asked: %+v", requests)
		}
		f.wantTransfers(p.ID) // accepted is not paid

		if got := f.apply(f.eventFor(p, attempts[0], "SUCCEEDED")); got != app.EventApplied {
			t.Fatalf("the success event was %s", got)
		}
		d := f.wantState(p.ID, domain.PaymentCompleted)
		f.wantAttempts(p.ID, "alpha SUCCEEDED")
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
		f.wantBalance("acc_1", 25000, 0)
		if !d.Payment.NextActionAt.IsZero() {
			t.Error("a completed payment is still scheduled")
		}
		wantHistory := []string{
			"payment.created", "risk.allowed", "attempt.created", "attempt.accepted",
			"attempt.succeeded", "payment.completed",
		}
		if got := historyTypes(d); !slices.Equal(got, wantHistory) {
			t.Errorf("history %v, want %v", got, wantHistory)
		}

		// The outbox: one event per state change, in sequence.
		var events []app.PaymentEvent
		for _, e := range f.published() {
			if e.PaymentID == p.ID {
				events = append(events, e)
			}
		}
		if len(events) != 3 {
			t.Fatalf("%d events were published, want 3", len(events))
		}
		wantTypes := []string{"payment.created", "payment.processing", "payment.completed"}
		wantStates := []string{"CREATED", "PROCESSING", "COMPLETED"}
		wantProviders := []string{"", "", "alpha"}
		seen := map[string]bool{}
		for i, e := range events {
			if e.Sequence != int64(i+1) || e.Type != wantTypes[i] || e.State != wantStates[i] || e.Provider != wantProviders[i] {
				t.Errorf("event %d: %+v", i+1, e)
			}
			if e.SchemaVersion != 1 || e.AccountID != "acc_1" || e.Direction != "DEPOSIT" || e.AmountMinor != 25000 ||
				e.Currency != "EUR" || e.FailureCode != "" {
				t.Errorf("event %d: %+v", i+1, e)
			}
			if _, ok := domain.NormaliseUUID(e.EventID); !ok || seen[e.EventID] {
				t.Errorf("event %d: event id %q is not a fresh UUID", i+1, e.EventID)
			}
			seen[e.EventID] = true
			if _, err := time.Parse(app.TimeLayout, e.OccurredAt); err != nil || !strings.HasSuffix(e.OccurredAt, "Z") {
				t.Errorf("event %d: occurred_at %q", i+1, e.OccurredAt)
			}
		}

		if f.metrics.Count("payment", "DEPOSIT", "COMPLETED") != 1 || f.metrics.Count("attempt", "alpha", "succeeded") != 1 ||
			f.metrics.Count("event", "applied") != 1 || f.metrics.Count("step", app.StepInitiate) != 1 {
			t.Error("the metrics do not show what happened")
		}
	})
}

func TestDuplicateAndOutOfOrderEventsChangeNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.live(p.ID)

		// succeeded comes first, three times, then pending, then failed.
		success := f.eventFor(p, a, "SUCCEEDED")
		if got := f.apply(success); got != app.EventApplied {
			t.Fatalf("the success event was %s", got)
		}
		settled := f.wantState(p.ID, domain.PaymentCompleted)
		for i := 0; i < 2; i++ {
			if got := f.apply(success); got != app.EventDuplicate {
				t.Errorf("copy %d of the success event was %s, want duplicate", i+1, got)
			}
		}
		if again := f.get(p.ID); !slices.Equal(again.History, settled.History) || again.Payment != settled.Payment {
			t.Error("a duplicate event changed the payment")
		}

		// The provider sends it again under a new id: taken in, recorded,
		// and still settled once.
		if got := f.apply(f.eventFor(p, a, "SUCCEEDED")); got != app.EventApplied {
			t.Errorf("the redelivered success was %s", got)
		}
		if got := f.apply(f.eventFor(p, a, "PENDING")); got != app.EventApplied {
			t.Errorf("the late pending event was %s", got)
		}
		// A late failure disagrees with the outcome. Nothing is reversed.
		if got := f.apply(f.eventFor(p, a, "FAILED")); got != app.EventContradiction {
			t.Errorf("the late failure was %s, want contradiction", got)
		}

		d := f.wantState(p.ID, domain.PaymentCompleted)
		f.wantAttempts(p.ID, "alpha SUCCEEDED")
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
		f.wantBalance("acc_1", 25000, 0)
		tail := historyTypes(d)[len(historyTypes(settled)):]
		if want := []string{"provider_event.succeeded", "provider_event.pending", "provider_event.contradiction"}; !slices.Equal(tail, want) {
			t.Errorf("the late events are in the history as %v, want %v", tail, want)
		}
		if got := f.publishedFor(p.ID); len(got) != 3 {
			t.Errorf("published %v, want three events", got)
		}
		if f.metrics.Count("event", "duplicate") != 2 || f.metrics.Count("event", "contradiction") != 1 {
			t.Error("duplicates and contradictions were not counted")
		}
	})
}

func TestPendingEventOnlyLeavesATrace(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.live(p.ID)
		before := f.get(p.ID)
		if got := f.apply(f.eventFor(p, a, "PENDING")); got != app.EventApplied {
			t.Fatalf("the pending event was %s", got)
		}
		after := f.wantState(p.ID, domain.PaymentProcessing)
		f.wantAttempts(p.ID, "alpha ACCEPTED")
		if !after.Payment.NextActionAt.Equal(before.Payment.NextActionAt) {
			t.Error("a pending event moved the next action time")
		}
		if got := historyTypes(after); got[len(got)-1] != "provider_event.pending" {
			t.Errorf("history %v", got)
		}
	})
}

func TestWithdrawalSuccessSettlesAndNeverReleases(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.drain()
		a := f.live(p.ID)
		if got := f.apply(f.eventFor(p, a, "SUCCEEDED")); got != app.EventApplied {
			t.Fatalf("the success event was %s", got)
		}
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantBalance("acc_1", 10000, 0)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE")

		// A failure that arrives afterwards must not give the money back.
		if got := f.apply(f.eventFor(p, a, "FAILED")); got != app.EventContradiction {
			t.Errorf("the late failure was %s, want contradiction", got)
		}
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantBalance("acc_1", 10000, 0)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE")
	})
}

func TestWithdrawalDefiniteFailureReleasesAndNeverSettles(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		f.gateway.ScriptInitiate("alpha", apptest.DeclinedFinal("account_closed"))
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.wantBalance("acc_1", 10000, 20000)
		f.drain()

		d := f.wantState(p.ID, domain.PaymentFailed)
		if d.Payment.FailureCode != "account_closed" {
			t.Errorf("failure code %q", d.Payment.FailureCode)
		}
		attempts := f.wantAttempts(p.ID, "alpha FAILED") // final: bravo is not tried
		f.wantBalance("acc_1", 30000, 0)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_RELEASE")
		if got := f.publishedFor(p.ID); !slices.Equal(got, []string{"1 payment.created", "2 payment.processing", "3 payment.failed"}) {
			t.Errorf("published %v", got)
		}

		// A success that arrives afterwards must not pay out what was
		// given back. It is recorded for a person to see.
		if got := f.apply(f.eventFor(p, attempts[0], "SUCCEEDED")); got != app.EventContradiction {
			t.Errorf("the late success was %s, want contradiction", got)
		}
		f.wantState(p.ID, domain.PaymentFailed)
		f.wantBalance("acc_1", 30000, 0)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_RELEASE")
	})
}

func TestRetryableDeclineFallsBackToTheNextProvider(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha", apptest.DeclinedRetryable("not_supported"))
		p := f.create(domain.Deposit, "acc_1", 25000)

		step := f.advance()
		if step.Calls != 3 { // risk check, alpha, bravo: all under one claim
			t.Errorf("the first step made %d calls, want 3", step.Calls)
		}
		f.wantState(p.ID, domain.PaymentProcessing)
		attempts := f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
		if attempts[0].FailureCode != "not_supported" {
			t.Errorf("the first attempt's failure code is %q", attempts[0].FailureCode)
		}
		if want := "routes t1, CARD/EUR: bravo is choice 2 of 2; alpha failed (not_supported)"; attempts[1].RoutingReason != want {
			t.Errorf("routing reason %q, want %q", attempts[1].RoutingReason, want)
		}

		f.apply(f.eventFor(p, attempts[1], "SUCCEEDED"))
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
		// The event says who decided the outcome.
		events := f.published()
		if last := events[len(events)-1]; last.Type != "payment.completed" || last.Provider != "bravo" {
			t.Errorf("the last event: %+v", last)
		}
	})
}

func TestUnavailableIsRetriedWithBackOffThenFallsBack(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		tries := testPolicy().MaxInitiateTries
		for i := 0; i < tries; i++ {
			f.gateway.ScriptInitiate("alpha", apptest.Unavailable())
		}
		p := f.create(domain.Deposit, "acc_1", 25000)

		for try := 1; try < tries; try++ {
			f.drain()
			attempts := f.wantAttempts(p.ID, "alpha INITIATING")
			if calls := f.gateway.InitiateCalls(attempts[0].ID); calls != try {
				t.Fatalf("after try %d the provider was called %d times", try, calls)
			}
			// The retry is a time in the future, not a sleep: until then
			// nothing is due and nobody is called.
			next := f.get(p.ID).Payment.NextActionAt
			if wait := next.Sub(f.get(p.ID).Payment.UpdatedAt); wait <= 0 || wait > testPolicy().InitiateBackoffMax {
				t.Fatalf("try %d: the retry is scheduled %v ahead", try, wait)
			}
			f.env.pass(testPolicy().InitiateBackoffMax)
		}
		f.drain()

		attempts := f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
		if attempts[0].FailureCode != domain.CodeProviderUnavailable {
			t.Errorf("failure code %q", attempts[0].FailureCode)
		}
		if calls := f.gateway.InitiateCalls(attempts[0].ID); calls != tries {
			t.Errorf("alpha was called %d times, want %d", calls, tries)
		}
		f.wantState(p.ID, domain.PaymentProcessing)
	})
}

func TestDeadlineExceededAsksForTheStatusBeforeAnythingElse(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha", apptest.DeadlineExceeded())
		f.gateway.ScriptStatus("alpha",
			apptest.StatusError(),                     // the first question gets no answer either
			apptest.Status(domain.StatusNotFound, ""), // too early to be believed
			apptest.Status(domain.StatusNotFound, ""))
		p := f.create(domain.Deposit, "acc_1", 25000)

		f.drain()
		// Unknown is not failure: no second provider yet.
		attempts := f.wantAttempts(p.ID, "alpha UNKNOWN")
		if f.gateway.StatusCalls(attempts[0].ID) != 0 {
			t.Fatal("the status was asked for with no wait at all")
		}

		f.env.pass(testPolicy().UnknownRetry)
		f.drain()
		f.wantAttempts(p.ID, "alpha UNKNOWN") // still unknown after a question without answer
		if f.gateway.StatusCalls(attempts[0].ID) != 1 {
			t.Fatalf("the status was asked for %d times, want 1", f.gateway.StatusCalls(attempts[0].ID))
		}

		// "Not found" a few seconds after the call timed out: the request
		// may still be on its way to the provider. It is written down and
		// asked again, and bravo is not tried.
		f.env.pass(2 * testPolicy().UnknownRetry)
		f.drain()
		d := f.wantState(p.ID, domain.PaymentProcessing)
		f.wantAttempts(p.ID, "alpha UNKNOWN")
		if f.gateway.StatusCalls(attempts[0].ID) != 2 {
			t.Fatalf("the status was asked for %d times, want 2", f.gateway.StatusCalls(attempts[0].ID))
		}
		if !slices.Contains(historyTypes(d), "attempt.status_not_found") {
			t.Errorf("the early \"not found\" is not in the history: %v", historyTypes(d))
		}
		if wait := d.Payment.NextActionAt.Sub(d.Attempts[0].UpdatedAt); wait > testPolicy().NotFoundAfter {
			t.Errorf("the next question is %v after the attempt became unknown, later than the minimum time", wait)
		}

		// The provider still does not know it after the minimum time. It
		// never took it. Only now is bravo tried.
		f.env.pass(testPolicy().NotFoundAfter)
		f.drain()
		after := f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
		if after[0].FailureCode != domain.CodeNotFoundAtProvider {
			t.Errorf("failure code %q", after[0].FailureCode)
		}
		if f.gateway.InitiateCalls(attempts[0].ID) != 1 {
			t.Errorf("Initiate was repeated for an attempt whose outcome was unknown")
		}
	})
}

// The case the minimum time is there for. The call to alpha timed out
// while the request was still on its way. A status question a moment
// later is answered "not found", and then alpha takes the payment. Had the
// first answer been believed, bravo would have it too.
func TestAProviderThatTakesThePaymentAfterSayingNotFoundKeepsIt(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 50000)
		f.gateway.ScriptInitiate("alpha", apptest.DeadlineExceeded())
		f.gateway.ScriptStatus("alpha",
			apptest.Status(domain.StatusNotFound, ""),
			apptest.Status(domain.StatusSucceeded, ""))
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.drain()

		f.env.pass(testPolicy().UnknownRetry)
		f.drain()
		f.wantAttempts(p.ID, "alpha UNKNOWN")
		f.wantBalance("acc_1", 30000, 20000) // the funds stay held

		f.env.pass(testPolicy().StatusAfter)
		f.drain()
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantAttempts(p.ID, "alpha SUCCEEDED")
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE")
		f.wantBalance("acc_1", 30000, 0)
		for _, r := range f.gateway.Requests() {
			if r.PaymentID == p.ID && r.Provider != "alpha" {
				t.Errorf("%s was asked to take a payment that alpha has", r.Provider)
			}
		}
	})
}

// A provider's own "pending" webhook shows that it has the attempt, just
// as a pending status answer does. After it, "not found" is no reason to
// try another provider.
func TestAPendingEventProvesTheProviderHasTheAttempt(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha", apptest.DeadlineExceeded())
		f.gateway.ScriptStatus("alpha", apptest.Status(domain.StatusNotFound, ""))
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.wantAttempts(p.ID, "alpha UNKNOWN")[0]

		if got := f.apply(f.eventFor(p, a, "PENDING")); got != app.EventApplied {
			t.Fatalf("the pending event was %s", got)
		}
		d := f.wantState(p.ID, domain.PaymentProcessing)
		f.wantAttempts(p.ID, "alpha ACCEPTED")
		if got := historyTypes(d); !slices.Equal(got[len(got)-2:], []string{"provider_event.pending", "attempt.accepted"}) {
			t.Errorf("history %v", got)
		}
		if f.metrics.Count("attempt", "alpha", "accepted") != 1 {
			t.Error("the accepted attempt was not counted")
		}

		// Long after the minimum time the provider says "not found".
		f.env.pass(testPolicy().NotFoundAfter + testPolicy().StatusAfter)
		f.drain()
		f.wantAttempts(p.ID, "alpha ACCEPTED")
		if f.gateway.StatusCalls(a.ID) != 1 {
			t.Errorf("the status was asked for %d times, want 1", f.gateway.StatusCalls(a.ID))
		}
	})
}

// The same for an attempt whose Initiate has not been answered yet: the
// event is faster than the answer, and no further call is needed.
func TestAPendingEventForAnAttemptThatIsStillInitiating(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha", apptest.Unavailable())
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.wantAttempts(p.ID, "alpha INITIATING")[0]

		if got := f.apply(f.eventFor(p, a, "PENDING")); got != app.EventApplied {
			t.Fatalf("the pending event was %s", got)
		}
		f.wantAttempts(p.ID, "alpha ACCEPTED")

		// The retry that was scheduled is not made.
		f.env.pass(testPolicy().InitiateBackoffMax)
		f.drain()
		if calls := f.gateway.InitiateCalls(a.ID); calls != 1 {
			t.Errorf("Initiate was called %d times, want 1", calls)
		}
		if got := f.apply(f.eventFor(p, a, "SUCCEEDED")); got != app.EventApplied {
			t.Fatalf("the success event was %s", got)
		}
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantAttempts(p.ID, "alpha SUCCEEDED")
	})
}

func TestDeadlineExceededWhereTheProviderDidTakeThePayment(t *testing.T) {
	everywhere(t, func(_ *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha", apptest.DeadlineExceeded())
		f.gateway.ScriptStatus("alpha", apptest.Status(domain.StatusSucceeded, ""))
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		f.env.pass(testPolicy().StatusAfter)
		f.drain()

		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantAttempts(p.ID, "alpha SUCCEEDED") // and bravo was never asked
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
		f.wantBalance("acc_1", 25000, 0)
	})
}

func TestPendingStatusProvesTheProviderHasTheAttempt(t *testing.T) {
	everywhere(t, func(_ *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha", apptest.DeadlineExceeded())
		f.gateway.ScriptStatus("alpha",
			apptest.Status(domain.StatusPending, ""),
			apptest.Status(domain.StatusNotFound, ""), // a provider that forgets
			apptest.Status(domain.StatusFailed, "expired"))
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()

		f.env.pass(testPolicy().StatusAfter)
		f.drain()
		f.wantAttempts(p.ID, "alpha ACCEPTED")

		// "Not found" for an attempt the provider had is no failure.
		f.env.pass(testPolicy().StatusAfter)
		f.drain()
		f.wantAttempts(p.ID, "alpha ACCEPTED")

		// Its own "failed" is.
		f.env.pass(testPolicy().StatusAfter)
		f.drain()
		f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
	})
}

func TestWhenEveryProviderFailsThePaymentFails(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		f.gateway.ScriptInitiate("alpha", apptest.DeclinedRetryable("not_supported"))
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.drain()
		attempts := f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
		f.wantBalance("acc_1", 10000, 20000) // one failed attempt releases nothing

		// The last provider reports a failure: the payment fails and the
		// hold is released, in the transaction of that event.
		if got := f.apply(f.eventFor(p, attempts[1], "FAILED")); got != app.EventApplied {
			t.Fatalf("the failure event was %s", got)
		}
		d := f.wantState(p.ID, domain.PaymentFailed)
		if d.Payment.FailureCode != "card_declined" {
			t.Errorf("failure code %q, want the last attempt's", d.Payment.FailureCode)
		}
		f.wantAttempts(p.ID, "alpha FAILED", "bravo FAILED")
		f.wantBalance("acc_1", 30000, 0)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_RELEASE")
		events := f.published()
		if last := events[len(events)-1]; last.Type != "payment.failed" || last.FailureCode != "card_declined" || last.Provider != "bravo" {
			t.Errorf("the last event: %+v", last)
		}
		if f.advance().Claimed {
			t.Error("a failed payment is still due")
		}
	})
}

func TestProviderFailureEventFallsBackInTheSameTransaction(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.live(p.ID)
		f.apply(f.eventFor(p, a, "FAILED"))

		// The event's transaction has already made the next attempt; the
		// call to the provider is the saga runner's.
		attempts := f.wantAttempts(p.ID, "alpha FAILED", "bravo INITIATING")
		if f.gateway.InitiateCalls(attempts[1].ID) != 0 {
			t.Fatal("the event's transaction called a provider")
		}
		f.drain()
		f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
	})
}

func TestALostWebhookIsFoundByTheStatusQuestion(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.drain()
		a := f.live(p.ID)
		f.gateway.ScriptStatus("alpha", apptest.Status(domain.StatusPending, ""), apptest.Status(domain.StatusSucceeded, ""))

		// Before PAYD_STATUS_AFTER has passed nobody asks.
		f.env.pass(testPolicy().StatusAfter - 10*time.Second)
		f.drain()
		if f.gateway.StatusCalls(a.ID) != 0 {
			t.Fatal("the status was asked for too early")
		}
		f.env.pass(10 * time.Second)
		f.drain()
		f.wantState(p.ID, domain.PaymentProcessing) // pending: keep waiting
		f.env.pass(testPolicy().StatusAfter)
		f.drain()

		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantBalance("acc_1", 10000, 0)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE")
		if f.gateway.StatusCalls(a.ID) != 2 {
			t.Errorf("the status was asked for %d times, want 2", f.gateway.StatusCalls(a.ID))
		}

		// The webhook turns up after all, under its own id: settled once.
		if got := f.apply(f.eventFor(p, a, "SUCCEEDED")); got != app.EventApplied {
			t.Errorf("the late webhook was %s", got)
		}
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE")
	})
}

func TestAtTheDeadlineAStuckPaymentGoesToReviewWithFundsHeld(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.drain()
		a := f.live(p.ID)

		// The provider says "pending" for ever.
		deadline := testPolicy().PaymentDeadline
		for waited := time.Duration(0); waited < deadline; waited += testPolicy().StatusAfter {
			f.wantState(p.ID, domain.PaymentProcessing)
			f.env.pass(testPolicy().StatusAfter)
			f.drain()
		}

		d := f.wantState(p.ID, domain.PaymentNeedsReview)
		f.wantAttempts(p.ID, "alpha ACCEPTED")
		f.wantBalance("acc_1", 10000, 20000) // held, for a person to decide
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD")
		if d.Payment.FailureCode != "" || !d.Payment.NextActionAt.IsZero() {
			t.Errorf("payment in review: %+v", d.Payment)
		}
		if got := f.publishedFor(p.ID); got[len(got)-1] != "3 payment.needs_review" {
			t.Errorf("published %v", got)
		}
		if f.advance().Claimed {
			t.Error("a payment in review is still due")
		}

		// A success after the deadline is stored on the payment. Nothing moves.
		if got := f.apply(f.eventFor(p, a, "SUCCEEDED")); got != app.EventApplied {
			t.Errorf("the late success was %s", got)
		}
		f.wantState(p.ID, domain.PaymentNeedsReview)
		f.wantAttempts(p.ID, "alpha SUCCEEDED")
		f.wantBalance("acc_1", 10000, 20000)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD")

		if err := f.svc.RefreshGauges(ctx); err != nil {
			t.Fatal(err)
		}
		if f.metrics.Review != 1 {
			t.Errorf("the gauge shows %d payments in review, want 1", f.metrics.Review)
		}
	})
}

func TestAPaymentNobodyWorkedOnGoesToReviewAtItsDeadline(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.env.pass(testPolicy().PaymentDeadline)
		f.drain()
		f.wantState(p.ID, domain.PaymentNeedsReview)
		if len(f.gateway.Requests()) != 0 || f.risk.calls.Load() != 0 {
			t.Error("a payment past its deadline was still worked on")
		}
	})
}

func TestAnotherAmountGoesToReviewAndSettlesNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		e := f.eventFor(p, f.live(p.ID), "SUCCEEDED")
		e.AmountMinor = 2500
		if got := f.apply(e); got != app.EventContradiction {
			t.Fatalf("the event was %s, want contradiction", got)
		}
		f.wantState(p.ID, domain.PaymentNeedsReview)
		f.wantTransfers(p.ID)
		f.wantBalance("acc_1", 0, 0)

		// The same for another currency.
		q := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		e = f.eventFor(q, f.live(q.ID), "SUCCEEDED")
		e.Currency = "USD"
		if got := f.apply(e); got != app.EventContradiction {
			t.Fatalf("the event was %s, want contradiction", got)
		}
		f.wantState(q.ID, domain.PaymentNeedsReview)
		f.wantTransfers(q.ID)
	})
}

func TestSuccessForAnAttemptThatWasGivenUpGoesToReview(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha", apptest.DeadlineExceeded())
		f.gateway.ScriptStatus("alpha", apptest.Status(domain.StatusNotFound, ""))
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		f.env.pass(testPolicy().StatusAfter)
		f.drain()
		attempts := f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")

		// alpha had the payment after all. Two providers may now move the
		// same money: nothing is settled, a person decides.
		if got := f.apply(f.eventFor(p, attempts[0], "SUCCEEDED")); got != app.EventContradiction {
			t.Fatalf("the event was %s, want contradiction", got)
		}
		f.wantState(p.ID, domain.PaymentNeedsReview)
		f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
		f.wantTransfers(p.ID)

		// bravo succeeds as well: recorded on the payment, nothing moves.
		f.apply(f.eventFor(p, attempts[1], "SUCCEEDED"))
		f.wantState(p.ID, domain.PaymentNeedsReview)
		f.wantAttempts(p.ID, "alpha FAILED", "bravo SUCCEEDED")
		f.wantTransfers(p.ID)
		f.wantBalance("acc_1", 0, 0)
	})
}

func TestACrashAfterTheProviderAcceptedRepeatsInitiateWithTheSameAttempt(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)

		// Transaction 1 claims, 2 stores the risk decision and the new
		// attempt, 3 would store the provider's answer: it never commits.
		f.store.CrashTransaction(3)
		if _, err := f.svc.AdvancePayment(ctx); !errors.Is(err, apptest.ErrCrash) {
			t.Fatalf("got %v, want the crash", err)
		}
		attempts := f.wantAttempts(p.ID, "alpha INITIATING")
		if f.gateway.InitiateCalls(attempts[0].ID) != 1 {
			t.Fatal("the provider was not called before the crash")
		}

		// The dead worker's claim still holds: nobody else may touch it.
		if f.advance().Claimed {
			t.Fatal("the payment was claimed while another claim was live")
		}
		f.env.pass(claimTTL + time.Second)
		f.drain()

		after := f.wantAttempts(p.ID, "alpha ACCEPTED")
		if after[0].ID != attempts[0].ID {
			t.Error("a second attempt was created")
		}
		if calls := f.gateway.InitiateCalls(attempts[0].ID); calls != 2 {
			t.Errorf("Initiate was called %d times for the attempt, want 2", calls)
		}
		if after[0].InitiateCalls != 2 {
			t.Errorf("the attempt counts %d calls, want 2", after[0].InitiateCalls)
		}
	})
}

// The contract says: UNAVAILABLE, a bounded number of times, then the next
// provider. That is only safe if no earlier call can have reached the
// provider. After a crash one may have.
func TestUnavailableAfterACrashedCallDoesNotFallBackBlindly(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		// The provider takes the first call and can then not be reached.
		calls := 0
		f.gateway.InitiateFunc = func(app.InitiateRequest) (app.InitiateAnswer, error) {
			if calls++; calls == 1 {
				return app.InitiateAnswer{Accepted: true}, nil
			}
			return app.InitiateAnswer{}, app.ErrProviderUnavailable
		}
		f.gateway.StatusFunc = func(app.StatusRequest) (app.StatusAnswer, error) {
			return app.StatusAnswer{Status: domain.StatusSucceeded}, nil
		}
		f.store.CrashTransaction(3) // the answer "accepted" is never stored
		if _, err := f.svc.AdvancePayment(ctx); !errors.Is(err, apptest.ErrCrash) {
			t.Fatalf("got %v, want the crash", err)
		}

		f.env.pass(claimTTL + time.Second)
		for i := 0; i < testPolicy().MaxInitiateTries; i++ {
			f.drain()
			f.env.pass(testPolicy().InitiateBackoffMax)
			if i < testPolicy().MaxInitiateTries-1 {
				f.wantAttempts(p.ID, "alpha INITIATING")
			}
		}
		// The tries are used up, but the attempt is not given up: bravo
		// is not asked while alpha may have the payment. The status
		// question then finds the payment at alpha.
		f.env.pass(testPolicy().StatusAfter)
		f.drain()
		d := f.wantState(p.ID, domain.PaymentCompleted)
		f.wantAttempts(p.ID, "alpha SUCCEEDED")
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
		if got := historyTypes(d); !slices.Contains(got, "attempt.unknown") {
			t.Errorf("history %v: the attempt never became UNKNOWN", got)
		}
		if calls != 1+testPolicy().MaxInitiateTries {
			t.Errorf("Initiate was called %d times, want %d", calls, 1+testPolicy().MaxInitiateTries)
		}
	})
}

func TestAWorkerWhoseClaimWasTakenOverStoresNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)

		// While the first worker's call is on the wire, its claim runs out
		// and a second worker does the whole step.
		inFlight := false
		f.gateway.BeforeInitiate = func(app.InitiateRequest) {
			if inFlight {
				return
			}
			inFlight = true
			f.env.pass(claimTTL + time.Second)
			if second := f.advance(); !second.Claimed {
				t.Error("the second worker could not take over a claim that had run out")
			}
		}
		_, err := f.svc.AdvancePayment(ctx)
		if !errors.Is(err, app.ErrClaimLost) {
			t.Fatalf("the first worker got %v, want a lost claim", err)
		}

		attempts := f.wantAttempts(p.ID, "alpha ACCEPTED")
		if calls := f.gateway.InitiateCalls(attempts[0].ID); calls != 2 {
			t.Errorf("Initiate was called %d times, want 2 (both with the same attempt id)", calls)
		}
		if got := historyTypes(f.get(p.ID)); !slices.Equal(got, []string{"payment.created", "risk.allowed", "attempt.created", "attempt.accepted"}) {
			t.Errorf("history %v: the answer was stored twice", got)
		}
	})
}

func TestAnEventThatOvertakesTheAnswerToInitiate(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		// The webhook is consumed while the call to Initiate is on the wire.
		f.gateway.BeforeInitiate = func(r app.InitiateRequest) {
			a := domain.Attempt{ID: r.AttemptID, Provider: r.Provider}
			if got := f.apply(f.eventFor(p, a, "SUCCEEDED")); got != app.EventApplied {
				t.Errorf("the event was %s", got)
			}
		}
		f.advance()
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantAttempts(p.ID, "alpha SUCCEEDED")
		f.wantTransfers(p.ID, "DEPOSIT_SETTLE")
		if f.advance().Claimed {
			t.Error("the completed payment is still due")
		}
	})
}

func TestAFailureEventThatOvertakesTheAnswerToInitiate(t *testing.T) {
	everywhere(t, func(_ *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		first := true
		f.gateway.BeforeInitiate = func(r app.InitiateRequest) {
			if !first {
				return
			}
			first = false
			f.apply(f.eventFor(p, domain.Attempt{ID: r.AttemptID, Provider: r.Provider}, "FAILED"))
		}
		// alpha answers "accepted" to the call, but its event said "failed"
		// first: the event stands, and the answer must not revive the attempt.
		f.drain()
		f.wantAttempts(p.ID, "alpha FAILED", "bravo ACCEPTED")
		f.wantState(p.ID, domain.PaymentProcessing)
	})
}

func TestManyWorkersNeverProcessOnePaymentTwice(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		const payments, workers = 30, 8
		var ids []string
		for i := 0; i < payments; i++ {
			ids = append(ids, f.create(domain.Deposit, "acc_1", 100).ID)
		}

		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for range workers {
			wg.Go(func() {
				// A worker stops after it found nothing a few times: a
				// payment another worker holds right now is skipped, not
				// waited for.
				for idle := 0; idle < 3; {
					out, err := f.svc.AdvancePayment(ctx)
					if err != nil {
						errs <- err
						return
					}
					if out.Claimed {
						idle = 0
					} else {
						idle++
						time.Sleep(5 * time.Millisecond)
					}
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("a worker failed: %v", err)
		}

		for _, id := range ids {
			attempts := f.wantAttempts(id, "alpha ACCEPTED")
			if calls := f.gateway.InitiateCalls(attempts[0].ID); calls != 1 {
				t.Errorf("payment %s: Initiate was called %d times", id, calls)
			}
		}
		if n := f.risk.calls.Load(); n != payments {
			t.Errorf("the risk check was asked %d times for %d payments", n, payments)
		}
		if n := len(f.gateway.Requests()); n != payments {
			t.Errorf("%d Initiate calls for %d payments", n, payments)
		}
	})
}

func TestRiskCheck(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		calls := len(f.gateway.Requests())

		// No answer is not a refusal: the payment waits and is asked about again.
		f.risk.err = errors.New("risk service down")
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.drain()
		f.wantState(p.ID, domain.PaymentCreated)
		f.wantBalance("acc_1", 10000, 20000)
		f.drain()
		if f.wantState(p.ID, domain.PaymentCreated); f.risk.calls.Load() != 2 { // one for the funding deposit
			t.Errorf("the risk check was asked %d times, want 2: the retry must wait", f.risk.calls.Load())
		}

		// A refusal fails the payment and releases the hold.
		f.risk.err, f.risk.decision = nil, app.RiskDecision{Allowed: false, Reason: "velocity"}
		f.env.pass(testPolicy().RiskRetry)
		f.drain()
		d := f.wantState(p.ID, domain.PaymentFailed)
		if d.Payment.FailureCode != domain.CodeRiskRefused {
			t.Errorf("failure code %q", d.Payment.FailureCode)
		}
		f.wantBalance("acc_1", 30000, 0)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_RELEASE")
		if len(d.Attempts) != 0 || len(f.gateway.Requests()) != calls {
			t.Error("a refused payment reached a provider")
		}
		if got := f.publishedFor(p.ID); !slices.Equal(got, []string{"1 payment.created", "2 payment.failed"}) {
			t.Errorf("published %v", got)
		}
	})
}

func TestOneClaimMakesABoundedNumberOfCalls(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		// A route long enough to need more calls than one claim may make.
		routes, err := domain.ParseRoutes([]byte(`{"version":"long","routes":[
			{"method":"CARD","currency":"EUR","providers":["p1","p2","p3","p4","p5","p6","p7","p8"]}]}`))
		if err != nil {
			t.Fatal(err)
		}
		f.gateway.InitiateFunc = func(app.InitiateRequest) (app.InitiateAnswer, error) {
			return app.InitiateAnswer{DeclineCode: "not_supported", RetryableElsewhere: true}, nil
		}
		svc, err := app.New(app.Config{
			Store: f.store, Gateway: f.gateway, Routes: routes, Policy: testPolicy(), MaxCalls: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		result, err := svc.CreatePayment(ctx, f.request(domain.Deposit, "acc_1", 100))
		if err != nil {
			t.Fatal(err)
		}
		claims := 0
		for {
			out, err := svc.AdvancePayment(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !out.Claimed {
				break
			}
			if claims++; out.Calls > 3 || claims > 10 {
				t.Fatalf("claim %d made %d calls, at most 3 are allowed", claims, out.Calls)
			}
		}
		// 1 risk check + 8 declines = 9 calls, 3 per claim, plus the
		// claim that finds no provider left.
		if claims < 3 {
			t.Errorf("the work was done in %d claims; the bound did not bind", claims)
		}
		d, err := svc.GetPayment(ctx, result.Payment.ID)
		if err != nil || d.Payment.State != domain.PaymentFailed || len(d.Attempts) != 8 {
			t.Fatalf("payment %s with %d attempts, %v; want FAILED with 8", d.Payment.State, len(d.Attempts), err)
		}
	})
}

func TestGaugesShowTheBacklogAndABalancedLedger(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		f.create(domain.Withdrawal, "acc_1", 20000)
		if err := f.svc.RefreshGauges(ctx); err != nil {
			t.Fatal(err)
		}
		// created, processing, completed for the deposit; created for the withdrawal.
		if f.metrics.Pending != 4 {
			t.Errorf("the outbox gauge shows %d, want 4", f.metrics.Pending)
		}
		if sum, ok := f.metrics.Imbalance["EUR"]; !ok || sum != 0 {
			t.Errorf("the ledger gauge for EUR shows %d (set: %v), want 0", sum, ok)
		}
		f.published()
		if err := f.svc.RefreshGauges(ctx); err != nil {
			t.Fatal(err)
		}
		if f.metrics.Pending != 0 || f.metrics.Review != 0 {
			t.Errorf("after publishing: %d pending, %d in review", f.metrics.Pending, f.metrics.Review)
		}
	})
}

// A provider's answer is stored under the limits of the provider events,
// counted the same way: in characters.
func TestAProvidersAnswerIsCutByCharactersNotBytes(t *testing.T) {
	const twoBytes = "é"
	accepted := func(ref string) apptest.InitiateStep {
		return apptest.InitiateStep{Answer: app.InitiateAnswer{Accepted: true, ProviderRef: ref}}
	}
	everywhere(t, func(t *testing.T, f *fixture) {
		f.gateway.ScriptInitiate("alpha",
			accepted(strings.Repeat(twoBytes, 128)),
			accepted(strings.Repeat(twoBytes, 127)+"€uro"),
			accepted("ref\x00-\xff"),
			apptest.DeclinedFinal(strings.Repeat(twoBytes, 70)))

		want := []struct{ ref, code string }{
			{ref: strings.Repeat(twoBytes, 128)},
			{ref: strings.Repeat(twoBytes, 127) + "€"},
			{ref: "ref-?"},
			{code: strings.Repeat(twoBytes, 64)},
		}
		for i, w := range want {
			p := f.create(domain.Deposit, "acc_1", 100)
			f.drain()
			attempts := f.get(p.ID).Attempts
			if len(attempts) != 1 {
				t.Fatalf("payment %d has %d attempts, want 1", i+1, len(attempts))
			}
			if attempts[0].ProviderRef != w.ref || attempts[0].FailureCode != w.code {
				t.Errorf("payment %d: stored reference %q and code %q, want %q and %q",
					i+1, attempts[0].ProviderRef, attempts[0].FailureCode, w.ref, w.code)
			}
		}
	})
}
