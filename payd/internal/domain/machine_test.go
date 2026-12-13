package domain_test

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// The fixtures of the table: one payment, created at t0, looked at one
// minute later.
var (
	t0  = time.Date(2026, 12, 1, 9, 15, 0, 0, time.UTC)
	now = t0.Add(time.Minute)

	policy = domain.Policy{
		PaymentDeadline:    15 * time.Minute,
		StatusAfter:        30 * time.Second,
		UnknownRetry:       2 * time.Second,
		MaxInitiateTries:   3,
		InitiateBackoff:    time.Second,
		InitiateBackoffMax: 8 * time.Second,
		RiskRetry:          2 * time.Second,
	}
	machine = domain.Machine{Policy: policy}
)

const (
	paymentID = "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11"
	a1        = "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01" // the first attempt, at alpha
	a2        = "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a02" // the second attempt, at bravo
	a9        = "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a09" // an attempt id nobody has seen
)

func payment(direction domain.Direction, state domain.PaymentState) domain.Payment {
	p := domain.Payment{
		ID:              paymentID,
		AccountID:       "acc_1001",
		Direction:       direction,
		AmountMinor:     25000,
		Currency:        "EUR",
		Method:          domain.Card,
		InstrumentToken: "tok_ok_0123456789",
		State:           state,
		CreatedAt:       t0,
		UpdatedAt:       t0,
		Deadline:        t0.Add(policy.PaymentDeadline),
		EventSeq:        2,
		HistorySeq:      5,
	}
	if !state.Final() {
		p.NextActionAt = t0
	}
	if state == domain.PaymentFailed {
		p.FailureCode = "declined"
	}
	return p
}

func attempt(id, provider string, state domain.AttemptState) domain.Attempt {
	a := domain.Attempt{
		ID: id, PaymentID: paymentID, Seq: 1, Provider: provider, State: state,
		RoutingReason: "test", CreatedAt: t0, UpdatedAt: t0,
	}
	if id == a2 {
		a.Seq = 2
	}
	if state == domain.AttemptFailed {
		a.FailureCode = "declined"
	}
	return a
}

// situation is one state a payment and its attempts can be in.
type situation struct {
	name     string
	state    domain.PaymentState
	attempts []domain.Attempt
}

var situations = []situation{
	{"new", "", nil},
	{"CREATED", domain.PaymentCreated, nil},
	{"PROCESSING, no attempt", domain.PaymentProcessing, nil},
	{"PROCESSING, a1 INITIATING", domain.PaymentProcessing, []domain.Attempt{attempt(a1, "alpha", domain.AttemptInitiating)}},
	{"PROCESSING, a1 ACCEPTED", domain.PaymentProcessing, []domain.Attempt{attempt(a1, "alpha", domain.AttemptAccepted)}},
	{"PROCESSING, a1 UNKNOWN", domain.PaymentProcessing, []domain.Attempt{attempt(a1, "alpha", domain.AttemptUnknown)}},
	{"PROCESSING, a1 FAILED", domain.PaymentProcessing, []domain.Attempt{attempt(a1, "alpha", domain.AttemptFailed)}},
	{"PROCESSING, a1 FAILED, a2 ACCEPTED", domain.PaymentProcessing, []domain.Attempt{
		attempt(a1, "alpha", domain.AttemptFailed), attempt(a2, "bravo", domain.AttemptAccepted)}},
	{"COMPLETED, a1 SUCCEEDED", domain.PaymentCompleted, []domain.Attempt{attempt(a1, "alpha", domain.AttemptSucceeded)}},
	{"FAILED, a1 FAILED", domain.PaymentFailed, []domain.Attempt{attempt(a1, "alpha", domain.AttemptFailed)}},
	{"NEEDS_REVIEW, a1 ACCEPTED", domain.PaymentNeedsReview, []domain.Attempt{attempt(a1, "alpha", domain.AttemptAccepted)}},
	{"NEEDS_REVIEW, a1 SUCCEEDED", domain.PaymentNeedsReview, []domain.Attempt{attempt(a1, "alpha", domain.AttemptSucceeded)}},
}

// namedEvent is one event of the table. Events about an attempt are about
// a1 unless the name says otherwise.
type namedEvent struct {
	name  string
	event domain.Event
}

func providerEvent(attemptID, provider string, status domain.ProviderStatus, amount int64) domain.Event {
	return domain.Event{
		Kind: domain.EventProviderEvent, At: now, EventID: provider + ":evt_1", Provider: provider,
		AttemptID: attemptID, Status: status, AmountMinor: amount, Currency: "EUR", Code: "card_declined",
	}
}

var events = []namedEvent{
	{"created", domain.Event{Kind: domain.EventCreated, At: now}},
	{"due", domain.Event{Kind: domain.EventDue, At: now}},
	{"due, at the deadline", domain.Event{Kind: domain.EventDue, At: t0.Add(policy.PaymentDeadline)}},
	{"deadline passed, too early", domain.Event{Kind: domain.EventDeadlinePassed, At: now}},
	{"deadline passed", domain.Event{Kind: domain.EventDeadlinePassed, At: t0.Add(policy.PaymentDeadline)}},
	{"risk allowed", domain.Event{Kind: domain.EventRiskDecided, At: now, Risk: domain.RiskAllowed}},
	{"risk refused", domain.Event{Kind: domain.EventRiskDecided, At: now, Risk: domain.RiskRefused}},
	{"risk unavailable", domain.Event{Kind: domain.EventRiskDecided, At: now, Risk: domain.RiskUnavailable}},
	{"route chosen: a9 at charlie", domain.Event{Kind: domain.EventRouteChosen, At: now, AttemptID: a9, Provider: "charlie", Reason: "test"}},
	{"route exhausted", domain.Event{Kind: domain.EventRouteExhausted, At: now, Reason: "test"}},
	{"initiate accepted", domain.Event{Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateAccepted, ProviderRef: "ch_1"}},
	{"initiate declined, retryable elsewhere", domain.Event{Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateDeclinedRetryable, Code: "not_supported"}},
	{"initiate declined, final", domain.Event{Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateDeclinedFinal, Code: "card_declined"}},
	{"initiate unavailable", domain.Event{Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateUnavailable}},
	{"initiate outcome unknown", domain.Event{Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateUnknown}},
	{"status not found", domain.Event{Kind: domain.EventStatusAnswered, At: now, AttemptID: a1, Status: domain.StatusNotFound}},
	{"status pending", domain.Event{Kind: domain.EventStatusAnswered, At: now, AttemptID: a1, Status: domain.StatusPending}},
	{"status succeeded", domain.Event{Kind: domain.EventStatusAnswered, At: now, AttemptID: a1, Status: domain.StatusSucceeded}},
	{"status failed", domain.Event{Kind: domain.EventStatusAnswered, At: now, AttemptID: a1, Status: domain.StatusFailed, Code: "card_declined"}},
	{"status unavailable", domain.Event{Kind: domain.EventStatusAnswered, At: now, AttemptID: a1, Status: domain.StatusUnavailable}},
	{"event pending", providerEvent(a1, "alpha", domain.StatusPending, 25000)},
	{"event succeeded", providerEvent(a1, "alpha", domain.StatusSucceeded, 25000)},
	{"event succeeded, other amount", providerEvent(a1, "alpha", domain.StatusSucceeded, 24999)},
	{"event failed", providerEvent(a1, "alpha", domain.StatusFailed, 25000)},
	{"event succeeded, unknown attempt", providerEvent(a9, "alpha", domain.StatusSucceeded, 25000)},
	{"event failed, unknown attempt", providerEvent(a9, "alpha", domain.StatusFailed, 25000)},
	{"event succeeded, a1 under another provider's name", providerEvent(a1, "bravo", domain.StatusSucceeded, 25000)},
}

// describe puts what an event did into one line: the payment's state, the
// attempts' states, what the caller has to do, and when the payment is
// looked at next (relative to the event).
func describe(before domain.Payment, e domain.Event, r domain.Result) string {
	if r.Verdict == domain.Ignored {
		return "ignored"
	}
	parts := []string{string(r.Payment.State)}
	if r.Payment.FailureCode != "" {
		parts[0] += "(" + r.Payment.FailureCode + ")"
	}
	for _, a := range r.Attempts {
		name := map[string]string{a1: "a1", a2: "a2", a9: "a9"}[a.ID]
		state := string(a.State)
		if a.FailureCode != "" && a.State == domain.AttemptFailed {
			state += "(" + a.FailureCode + ")"
		}
		parts = append(parts, name+"="+state)
	}
	for _, effect := range r.Effects {
		switch effect.Kind {
		case domain.EffectHoldFunds:
			parts = append(parts, "+HOLD")
		case domain.EffectSettleDeposit:
			parts = append(parts, "+DEPOSIT_SETTLE("+effect.Provider+")")
		case domain.EffectSettleWithdrawal:
			parts = append(parts, "+WITHDRAWAL_SETTLE("+effect.Provider+")")
		case domain.EffectReleaseHold:
			parts = append(parts, "+RELEASE")
		case domain.EffectCreateAttempt:
			parts = append(parts, "+attempt")
		case domain.EffectChooseRoute:
			parts = append(parts, "route?")
		case domain.EffectCallRisk:
			parts = append(parts, "call-risk")
		case domain.EffectCallInitiate:
			parts = append(parts, "call-initiate")
		case domain.EffectCallStatus:
			parts = append(parts, "call-status")
		case domain.EffectEmitPaymentEvent:
			emitted := "emit:" + strings.TrimPrefix(effect.EventType, "payment.")
			if effect.Provider != "" {
				emitted += "(" + effect.Provider + ")"
			}
			parts = append(parts, emitted)
		}
	}
	switch next := r.Payment.NextActionAt; {
	case next.Equal(before.NextActionAt):
		// unchanged: not shown
	case next.IsZero():
		parts = append(parts, "next:never")
	default:
		parts = append(parts, "next:+"+next.Sub(e.At).String())
	}
	if r.Verdict == domain.Contradiction {
		parts = append(parts, "CONTRADICTION")
	}
	return strings.Join(parts, " ")
}

// TestEveryStateAgainstEveryEvent is the state machine as a table. A cell
// that is not listed must be "ignored": the event changes nothing there.
// Jitter is 0, so every back-off is at its shortest (half the nominal wait).
func TestEveryStateAgainstEveryEvent(t *testing.T) {
	type cell = tableCell
	got := map[cell]string{}
	for _, ev := range events {
		for _, sit := range situations {
			p := payment(domain.Deposit, sit.state)
			got[cell{ev.name, sit.name}] = describe(p, ev.event, machine.Apply(p, sit.attempts, ev.event))
		}
	}

	if os.Getenv("PRINT_STATE_TABLE") != "" {
		for _, ev := range events {
			for _, sit := range situations {
				if d := got[cell{ev.name, sit.name}]; d != "ignored" {
					fmt.Printf("\t{%q, %q}: %q,\n", ev.name, sit.name, d)
				}
			}
		}
	}

	for c, want := range wantTable {
		if _, ok := got[c]; !ok {
			t.Errorf("the table names a cell that does not exist: %q in %q", c.event, c.situation)
			continue
		}
		if got[c] != want {
			t.Errorf("%s, in %s:\n got %s\nwant %s", c.event, c.situation, got[c], want)
		}
	}
	var unlisted []string
	for c, d := range got {
		if _, listed := wantTable[c]; !listed && d != "ignored" {
			unlisted = append(unlisted, fmt.Sprintf("%s, in %s: %s", c.event, c.situation, d))
		}
	}
	sort.Strings(unlisted)
	for _, line := range unlisted {
		t.Errorf("not in the table, so it must be ignored: %s", line)
	}
}

// TestWhatHoldsInEveryCell checks, for every state against every event and
// for both directions, the rules that must hold whatever the table says.
func TestWhatHoldsInEveryCell(t *testing.T) {
	for _, direction := range []domain.Direction{domain.Deposit, domain.Withdrawal} {
		for _, sit := range situations {
			for _, ev := range events {
				name := fmt.Sprintf("%s/%s/%s", direction, sit.name, ev.name)
				p := payment(direction, sit.state)
				before := slices.Clone(sit.attempts)

				r := machine.Apply(p, sit.attempts, ev.event)

				if !reflect.DeepEqual(sit.attempts, before) {
					t.Fatalf("%s: the input was changed", name)
				}
				if again := machine.Apply(p, sit.attempts, ev.event); !reflect.DeepEqual(r, again) {
					t.Errorf("%s: the same input gave two answers", name)
				}
				checkStep(t, name, p, sit.attempts, r)

				// The event once more, on the new state: a repeat never
				// moves money and never undoes anything.
				repeat := machine.Apply(r.Payment, r.Attempts, ev.event)
				checkStep(t, name+" (repeated)", r.Payment, r.Attempts, repeat)
				for _, effect := range repeat.Effects {
					if isLedger(effect.Kind) {
						t.Errorf("%s: the repeated event moves money again", name)
					}
				}
			}
		}
	}
}

func isLedger(k domain.EffectKind) bool {
	return k == domain.EffectHoldFunds || k == domain.EffectSettleDeposit ||
		k == domain.EffectSettleWithdrawal || k == domain.EffectReleaseHold
}

// checkStep checks one answer of the state machine against the rules of
// the contract.
func checkStep(t *testing.T, name string, p domain.Payment, attempts []domain.Attempt, r domain.Result) {
	t.Helper()
	fail := func(format string, args ...any) {
		t.Helper()
		t.Errorf("%s: %s", name, fmt.Sprintf(format, args...))
	}

	if r.Verdict == domain.Ignored {
		if r.Payment != p || !reflect.DeepEqual(r.Attempts, slices.Clone(attempts)) || len(r.Effects) != 0 {
			fail("an ignored event changed something")
		}
		return
	}

	// A final state never changes.
	if p.State.Final() && r.Payment.State != p.State {
		fail("the final state %s became %s", p.State, r.Payment.State)
	}
	// What the client asked for never changes.
	if r.Payment.ID != p.ID || r.Payment.AccountID != p.AccountID || r.Payment.AmountMinor != p.AmountMinor ||
		r.Payment.Currency != p.Currency || r.Payment.Direction != p.Direction {
		fail("the payment's own data changed")
	}
	// Scheduled exactly while not final, and never past the deadline.
	if r.Payment.State.Final() != r.Payment.NextActionAt.IsZero() {
		fail("state %s with next action at %v", r.Payment.State, r.Payment.NextActionAt)
	}
	if r.Payment.NextActionAt.After(r.Payment.Deadline) {
		fail("the next action is after the deadline")
	}
	if r.Payment.FailureCode != "" && r.Payment.State != domain.PaymentFailed {
		fail("a failure code on a payment that is %s", r.Payment.State)
	}

	// Attempts: at most one that is not FAILED; ended ones stay as they are.
	notFailed := 0
	for _, a := range r.Attempts {
		if a.State != domain.AttemptFailed {
			notFailed++
		}
	}
	if notFailed > 1 {
		fail("%d attempts are not FAILED", notFailed)
	}
	for i, old := range attempts {
		if i >= len(r.Attempts) || r.Attempts[i].ID != old.ID {
			fail("an attempt disappeared")
			continue
		}
		if !old.State.Live() && r.Attempts[i].State != old.State {
			fail("the ended attempt %s became %s", old.State, r.Attempts[i].State)
		}
	}
	if len(r.Attempts) > len(attempts)+1 {
		fail("more than one new attempt")
	}

	// Effects.
	var ledger []domain.EffectKind
	emits, created := 0, 0
	for _, effect := range r.Effects {
		switch {
		case isLedger(effect.Kind):
			ledger = append(ledger, effect.Kind)
		case effect.Kind == domain.EffectEmitPaymentEvent:
			emits++
			if effect.Sequence != p.EventSeq+int64(emits) {
				fail("event sequence %d after %d", effect.Sequence, p.EventSeq)
			}
		case effect.Kind == domain.EffectCreateAttempt:
			created++
		case effect.Kind == domain.EffectRecordHistory:
			if effect.History.Type == "" || effect.History.Seq <= p.HistorySeq {
				fail("a history entry without type or with a used sequence")
			}
		}
	}
	changed := r.Payment.State != p.State
	if (emits == 1) != changed || emits > 1 {
		fail("%d payment events for a state change from %q to %q", emits, p.State, r.Payment.State)
	}
	if r.Payment.EventSeq != p.EventSeq+int64(emits) {
		fail("the payment's event sequence does not match its events")
	}
	if created != len(r.Attempts)-len(attempts) {
		fail("%d create effects for %d new attempts", created, len(r.Attempts)-len(attempts))
	}

	// Money moves only together with the state change it belongs to.
	var want []domain.EffectKind
	switch {
	case !changed:
	case r.Payment.State == domain.PaymentCreated && p.Direction == domain.Withdrawal:
		want = []domain.EffectKind{domain.EffectHoldFunds}
	case r.Payment.State == domain.PaymentCompleted && p.Direction == domain.Deposit:
		want = []domain.EffectKind{domain.EffectSettleDeposit}
	case r.Payment.State == domain.PaymentCompleted && p.Direction == domain.Withdrawal:
		want = []domain.EffectKind{domain.EffectSettleWithdrawal}
	case r.Payment.State == domain.PaymentFailed && p.Direction == domain.Withdrawal:
		want = []domain.EffectKind{domain.EffectReleaseHold}
	}
	if !slices.Equal(ledger, want) {
		fail("ledger effects %v, want %v (state %q to %q)", ledger, want, p.State, r.Payment.State)
	}
	// A completed payment has exactly one succeeded attempt.
	if r.Payment.State == domain.PaymentCompleted {
		succeeded := 0
		for _, a := range r.Attempts {
			if a.State == domain.AttemptSucceeded {
				succeeded++
			}
		}
		if succeeded != 1 {
			fail("COMPLETED with %d succeeded attempts", succeeded)
		}
	}
}

func TestWithdrawalMovesMoneyOnceAndOneWay(t *testing.T) {
	holdOf := func(r domain.Result) []domain.EffectKind {
		var kinds []domain.EffectKind
		for _, e := range r.Effects {
			if isLedger(e.Kind) {
				kinds = append(kinds, e.Kind)
			}
		}
		return kinds
	}
	accepted := []domain.Attempt{attempt(a1, "alpha", domain.AttemptAccepted)}

	created := machine.Apply(payment(domain.Withdrawal, ""), nil, domain.Event{Kind: domain.EventCreated, At: t0})
	if got := holdOf(created); !slices.Equal(got, []domain.EffectKind{domain.EffectHoldFunds}) {
		t.Errorf("creating a withdrawal: ledger effects %v, want the hold", got)
	}
	// The hold is the first effect: if it fails nothing else is written.
	if created.Effects[0].Kind != domain.EffectHoldFunds {
		t.Errorf("the hold is not the first effect")
	}

	p := payment(domain.Withdrawal, domain.PaymentProcessing)
	settled := machine.Apply(p, accepted, providerEvent(a1, "alpha", domain.StatusSucceeded, 25000))
	if got := holdOf(settled); !slices.Equal(got, []domain.EffectKind{domain.EffectSettleWithdrawal}) {
		t.Errorf("success: ledger effects %v, want the settlement", got)
	}

	refused := machine.Apply(p, []domain.Attempt{attempt(a1, "alpha", domain.AttemptInitiating)},
		domain.Event{Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateDeclinedFinal})
	if got := holdOf(refused); !slices.Equal(got, []domain.EffectKind{domain.EffectReleaseHold}) {
		t.Errorf("final decline: ledger effects %v, want the release", got)
	}

	// Review, by deadline or by a wrong amount: the funds stay held.
	for _, e := range []domain.Event{
		{Kind: domain.EventDeadlinePassed, At: p.Deadline},
		providerEvent(a1, "alpha", domain.StatusSucceeded, 1),
	} {
		r := machine.Apply(p, accepted, e)
		if r.Payment.State != domain.PaymentNeedsReview || len(holdOf(r)) != 0 {
			t.Errorf("review: state %s, ledger effects %v; want NEEDS_REVIEW and none", r.Payment.State, holdOf(r))
		}
	}

	// A failed attempt alone releases nothing: the next provider may pay out.
	failed := machine.Apply(p, accepted, providerEvent(a1, "alpha", domain.StatusFailed, 25000))
	if failed.Payment.State != domain.PaymentProcessing || len(holdOf(failed)) != 0 {
		t.Errorf("a failed attempt: state %s, ledger effects %v", failed.Payment.State, holdOf(failed))
	}
}

func TestInitiateRetriesAreBoundedAndBackOff(t *testing.T) {
	p := payment(domain.Deposit, domain.PaymentProcessing)
	attempts := []domain.Attempt{attempt(a1, "alpha", domain.AttemptInitiating)}
	unavailable := func(jitter float64) domain.Event {
		return domain.Event{Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateUnavailable, Jitter: jitter}
	}

	// Tries 1 and 2 of 3 are retried later, each wait within [half, full]
	// of a nominal wait that doubles.
	nominal := policy.InitiateBackoff
	for try := 1; try < policy.MaxInitiateTries; try++ {
		low := machine.Apply(p, attempts, unavailable(0))
		high := machine.Apply(p, attempts, unavailable(0.999999))
		if low.Attempts[0].State != domain.AttemptInitiating || low.Attempts[0].InitiateTries != try {
			t.Fatalf("try %d: attempt %+v", try, low.Attempts[0])
		}
		if wait := low.Payment.NextActionAt.Sub(now); wait != nominal/2 {
			t.Errorf("try %d: the shortest wait is %v, want %v", try, wait, nominal/2)
		}
		if wait := high.Payment.NextActionAt.Sub(now); wait <= nominal/2 || wait > nominal {
			t.Errorf("try %d: the longest wait is %v, want within (%v, %v]", try, wait, nominal/2, nominal)
		}
		for _, e := range low.Effects {
			if e.Kind == domain.EffectChooseRoute || e.Kind == domain.EffectCallInitiate {
				t.Errorf("try %d: the machine wants to act at once", try)
			}
		}
		p, attempts = low.Payment, low.Attempts
		nominal *= 2
	}

	// The last try: the attempt is given up and a route is asked for.
	last := machine.Apply(p, attempts, unavailable(0))
	if a := last.Attempts[0]; a.State != domain.AttemptFailed || a.FailureCode != domain.CodeProviderUnavailable {
		t.Errorf("after the last try: attempt %+v", a)
	}
	if !slices.ContainsFunc(last.Effects, func(e domain.Effect) bool { return e.Kind == domain.EffectChooseRoute }) {
		t.Error("after the last try no route is asked for")
	}
}

func TestBackOffNeverExceedsItsLimit(t *testing.T) {
	long := policy
	long.MaxInitiateTries = 40
	m := domain.Machine{Policy: long}
	p := payment(domain.Deposit, domain.PaymentProcessing)
	p.Deadline = t0.Add(1000 * time.Hour)
	attempts := []domain.Attempt{attempt(a1, "alpha", domain.AttemptInitiating)}
	for try := 1; try < long.MaxInitiateTries; try++ {
		r := m.Apply(p, attempts, domain.Event{
			Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateUnavailable, Jitter: 0.999999,
		})
		if wait := r.Payment.NextActionAt.Sub(now); wait <= 0 || wait > long.InitiateBackoffMax {
			t.Fatalf("try %d: wait %v, want within (0, %v]", try, wait, long.InitiateBackoffMax)
		}
		p, attempts = r.Payment, r.Attempts
	}
}

// A call that got no stored answer may have reached the provider. When the
// provider then cannot be reached, giving the attempt up would allow a
// second provider to move the same money.
func TestUnavailableAfterALostAnswerIsNotAFailure(t *testing.T) {
	p := payment(domain.Deposit, domain.PaymentProcessing)
	a := attempt(a1, "alpha", domain.AttemptInitiating)
	a.InitiateCalls = policy.MaxInitiateTries + 1 // one call more than answers
	a.InitiateTries = policy.MaxInitiateTries - 1

	r := machine.Apply(p, []domain.Attempt{a}, domain.Event{
		Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateUnavailable,
	})
	if got := r.Attempts[0].State; got != domain.AttemptUnknown {
		t.Fatalf("the attempt is %s, want UNKNOWN", got)
	}
	for _, e := range r.Effects {
		if e.Kind == domain.EffectChooseRoute {
			t.Error("a second provider is asked for while the first may have the payment")
		}
	}

	// With as many calls as answers, the same answer is a plain failure.
	a.InitiateCalls = policy.MaxInitiateTries
	r = machine.Apply(p, []domain.Attempt{a}, domain.Event{
		Kind: domain.EventInitiateAnswered, At: now, AttemptID: a1, Initiate: domain.InitiateUnavailable,
	})
	if got := r.Attempts[0].State; got != domain.AttemptFailed {
		t.Fatalf("the attempt is %s, want FAILED", got)
	}
}

func TestStatusQuestionsForAnUnknownAttemptBackOffUpToTheSweepInterval(t *testing.T) {
	p := payment(domain.Deposit, domain.PaymentProcessing)
	attempts := []domain.Attempt{attempt(a1, "alpha", domain.AttemptUnknown)}
	nominal := policy.UnknownRetry * 2 // the first question was scheduled when the attempt became unknown
	for i := 0; i < 8; i++ {
		r := machine.Apply(p, attempts, domain.Event{
			Kind: domain.EventStatusAnswered, At: now, AttemptID: a1, Status: domain.StatusUnavailable, Jitter: 0.999999,
		})
		want := min(nominal, policy.StatusAfter)
		if wait := r.Payment.NextActionAt.Sub(now); wait <= want/2 || wait > want {
			t.Errorf("question %d: wait %v, want within (%v, %v]", i+1, wait, want/2, want)
		}
		if r.Attempts[0].State != domain.AttemptUnknown {
			t.Fatalf("question %d: the attempt became %s", i+1, r.Attempts[0].State)
		}
		p, attempts = r.Payment, r.Attempts
		nominal *= 2
	}
}

func TestNothingIsScheduledPastTheDeadline(t *testing.T) {
	p := payment(domain.Deposit, domain.PaymentProcessing)
	late := p.Deadline.Add(-time.Second)
	r := machine.Apply(p, []domain.Attempt{attempt(a1, "alpha", domain.AttemptInitiating)}, domain.Event{
		Kind: domain.EventInitiateAnswered, At: late, AttemptID: a1, Initiate: domain.InitiateAccepted,
	})
	if !r.Payment.NextActionAt.Equal(p.Deadline) {
		t.Errorf("next action at %v, want the deadline %v", r.Payment.NextActionAt, p.Deadline)
	}
}

func TestCreatedSetsTheDeadlineFromTheEventTime(t *testing.T) {
	fresh := payment(domain.Deposit, "")
	fresh.CreatedAt, fresh.UpdatedAt, fresh.Deadline, fresh.NextActionAt = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	fresh.EventSeq, fresh.HistorySeq = 0, 0

	r := machine.Apply(fresh, nil, domain.Event{Kind: domain.EventCreated, At: t0})
	p := r.Payment
	if p.State != domain.PaymentCreated || !p.CreatedAt.Equal(t0) || !p.UpdatedAt.Equal(t0) ||
		!p.Deadline.Equal(t0.Add(policy.PaymentDeadline)) || !p.NextActionAt.Equal(t0) {
		t.Errorf("created payment: %+v", p)
	}
	if p.EventSeq != 1 {
		t.Errorf("the first event has sequence %d, want 1", p.EventSeq)
	}
}

func TestHistorySaysWhatHappened(t *testing.T) {
	p := payment(domain.Deposit, domain.PaymentProcessing)
	r := machine.Apply(p, []domain.Attempt{attempt(a1, "alpha", domain.AttemptAccepted)},
		providerEvent(a1, "alpha", domain.StatusSucceeded, 24999))
	var types, details []string
	for _, e := range r.Effects {
		if e.Kind == domain.EffectRecordHistory {
			types = append(types, e.History.Type)
			details = append(details, e.History.Detail)
			if !e.History.At.Equal(now) {
				t.Errorf("history entry at %v, want the event time", e.History.At)
			}
		}
	}
	if !slices.Equal(types, []string{"provider_event.contradiction", "payment.needs_review"}) {
		t.Errorf("history types %v", types)
	}
	// Both amounts are in the entry, so a person can see the difference.
	if !strings.Contains(details[0], "249.99 EUR") || !strings.Contains(details[0], "250.00 EUR") {
		t.Errorf("the contradiction does not show both amounts: %s", details[0])
	}
}

func TestPolicyValidate(t *testing.T) {
	if err := domain.DefaultPolicy().Validate(); err != nil {
		t.Fatalf("the default policy is refused: %v", err)
	}
	bad := []func(*domain.Policy){
		func(p *domain.Policy) { p.PaymentDeadline = 0 },
		func(p *domain.Policy) { p.StatusAfter = -time.Second },
		func(p *domain.Policy) { p.UnknownRetry = 0 },
		func(p *domain.Policy) { p.MaxInitiateTries = 0 },
		func(p *domain.Policy) { p.InitiateBackoff = 0 },
		func(p *domain.Policy) { p.InitiateBackoffMax = p.InitiateBackoff - 1 },
		func(p *domain.Policy) { p.RiskRetry = 0 },
	}
	for i, change := range bad {
		p := domain.DefaultPolicy()
		change(&p)
		if err := p.Validate(); err == nil {
			t.Errorf("bad policy %d was accepted", i+1)
		}
	}
}
