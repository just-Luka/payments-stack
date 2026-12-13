package app_test

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// TestWhateverHappensTheBooksStayRight throws random sequences of requests,
// gateway answers, provider events, crashes and waits at the service and
// checks after every single step that money and state still agree.
//
// Nothing here assumes a sensible provider. It may accept and then say
// "not found", report success for an attempt that was declined, name
// another amount, or send the same event again a day later. Steps are cut
// off before their commit, which is what a crash looks like from outside.
func TestWhateverHappensTheBooksStayRight(t *testing.T) {
	for _, environment := range environments {
		t.Run(environment.name, func(t *testing.T) {
			// A number given on the command line (-rapid.checks) wins.
			if environment.propertyChecks > 0 && !flagGiven("rapid.checks") {
				setFlag(t, "rapid.checks", strconv.Itoa(environment.propertyChecks))
			}
			setFlag(t, "rapid.steps", "60")
			e := environment.make(t)
			rapid.Check(t, func(rt *rapid.T) {
				e.reset()
				m := &model{rt: rt, f: newFixture(rt, e), finals: map[string]finalState{}}
				rt.Repeat(map[string]func(*rapid.T){
					"create":             m.create,
					"repeat a create":    m.repeatCreate,
					"advance":            m.advance,
					"advance and crash":  m.advanceAndCrash,
					"let time pass":      m.letTimePass,
					"provider event":     m.providerEvent,
					"old event again":    m.oldEventAgain,
					"event and crash":    m.eventAndCrash,
					"relay takes events": m.relay,
					"":                   m.check,
				})
			})
		})
	}
}

// flagGiven reports whether a flag was set on the command line.
func flagGiven(name string) bool {
	given := false
	flag.Visit(func(f *flag.Flag) { given = given || f.Name == name })
	return given
}

// setFlag sets a flag for the rest of the test.
func setFlag(t *testing.T, name, value string) {
	t.Helper()
	old := flag.Lookup(name).Value.String()
	if err := flag.Set(name, value); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = flag.Set(name, old) })
}

// model drives one service and remembers what it must check later.
type model struct {
	rt       *rapid.T
	f        *fixture
	requests []app.CreateRequest // every create request that was sent
	events   []app.ProviderEvent // every provider event that was sent
	finals   map[string]finalState
	sent     map[string]int64 // per payment, the last sequence a relay sent
}

// finalState is what a payment looked like when it became final.
type finalState struct {
	state     domain.PaymentState
	transfers []string
}

var (
	accounts  = []string{"acc_a", "acc_b"}
	providers = []string{"alpha", "bravo"}
)

func (m *model) create(rt *rapid.T) {
	req := app.CreateRequest{
		IdempotencyKey:  fmt.Sprintf("key-%d", len(m.requests)+1),
		AccountID:       rapid.SampledFrom(accounts).Draw(rt, "account"),
		Direction:       rapid.SampledFrom([]domain.Direction{domain.Deposit, domain.Deposit, domain.Withdrawal}).Draw(rt, "direction"),
		AmountMinor:     rapid.Int64Range(1, 5000).Draw(rt, "amount"),
		Currency:        "EUR",
		Method:          rapid.SampledFrom([]domain.Method{domain.Card, domain.Card, domain.BankTransfer, domain.EWallet}).Draw(rt, "method"),
		InstrumentToken: "tok_ok_0123456789",
	}
	m.requests = append(m.requests, req)
	m.send(req)
}

// repeatCreate sends an earlier request again, as it was or with another amount.
func (m *model) repeatCreate(rt *rapid.T) {
	if len(m.requests) == 0 {
		rt.Skip("nothing was created yet")
	}
	req := rapid.SampledFrom(m.requests).Draw(rt, "request")
	if rapid.Bool().Draw(rt, "with another amount") {
		req.AmountMinor++
	}
	m.send(req)
}

func (m *model) send(req app.CreateRequest) {
	before := len(m.f.env.paymentIDs())
	result, err := m.f.svc.CreatePayment(ctx, req)
	after := len(m.f.env.paymentIDs())
	switch {
	case err == nil && !result.Replayed:
		if after != before+1 {
			m.rt.Fatalf("a create stored %d payments", after-before)
		}
	case err == nil,
		errors.Is(err, app.ErrInsufficientFunds), errors.Is(err, app.ErrNoRoute), errors.Is(err, app.ErrIdempotencyConflict):
		if after != before {
			m.rt.Fatalf("a create that answered %v (replayed: %v) stored a payment", err, result.Replayed)
		}
	default:
		m.rt.Fatalf("create: %v", err)
	}
}

// script makes the gateway answer the next calls with random answers.
func (m *model) script(rt *rapid.T) {
	initiate := rapid.SliceOfN(rapid.SampledFrom([]string{
		"accepted", "accepted", "accepted", "declined-retryable", "declined-final", "unavailable", "deadline",
	}), app.DefaultMaxCalls, app.DefaultMaxCalls).Draw(rt, "initiate answers")
	status := rapid.SliceOfN(rapid.SampledFrom([]string{
		"NOT_FOUND", "PENDING", "PENDING", "SUCCEEDED", "FAILED", "error",
	}), app.DefaultMaxCalls, app.DefaultMaxCalls).Draw(rt, "status answers")

	m.f.gateway.InitiateFunc = func(app.InitiateRequest) (app.InitiateAnswer, error) {
		answer := initiate[0]
		initiate = append(initiate[1:], answer)
		switch answer {
		case "accepted":
			return app.InitiateAnswer{Accepted: true, ProviderRef: "ref"}, nil
		case "declined-retryable":
			return app.InitiateAnswer{DeclineCode: "not_supported", RetryableElsewhere: true}, nil
		case "declined-final":
			return app.InitiateAnswer{DeclineCode: "card_declined"}, nil
		case "unavailable":
			return app.InitiateAnswer{}, app.ErrProviderUnavailable
		}
		return app.InitiateAnswer{}, apptest.ErrDeadlineExceeded
	}
	m.f.gateway.StatusFunc = func(app.StatusRequest) (app.StatusAnswer, error) {
		answer := status[0]
		status = append(status[1:], answer)
		switch answer {
		case "NOT_FOUND":
			return app.StatusAnswer{Status: domain.StatusNotFound}, nil
		case "PENDING":
			return app.StatusAnswer{Status: domain.StatusPending}, nil
		case "SUCCEEDED":
			return app.StatusAnswer{Status: domain.StatusSucceeded}, nil
		case "FAILED":
			return app.StatusAnswer{Status: domain.StatusFailed, FailureCode: "expired"}, nil
		}
		return app.StatusAnswer{}, apptest.ErrDeadlineExceeded
	}
}

func (m *model) advance(rt *rapid.T) {
	m.script(rt)
	if _, err := m.f.svc.AdvancePayment(ctx); err != nil {
		rt.Fatalf("advance: %v", err)
	}
}

// advanceAndCrash cuts one of the step's transactions off before its
// commit. The claim is left behind, as a dead worker would leave it.
func (m *model) advanceAndCrash(rt *rapid.T) {
	m.script(rt)
	m.f.store.CrashTransaction(rapid.IntRange(1, 4).Draw(rt, "transaction that crashes"))
	_, err := m.f.svc.AdvancePayment(ctx)
	m.f.store.CrashTransaction(0)
	if err != nil && !errors.Is(err, apptest.ErrCrash) {
		rt.Fatalf("advance: %v", err)
	}
}

func (m *model) letTimePass(rt *rapid.T) {
	m.f.env.pass(rapid.SampledFrom([]time.Duration{
		time.Second, 9 * time.Second, 31 * time.Second, claimTTL + time.Second, 6 * time.Minute, 16 * time.Minute,
	}).Draw(rt, "wait"))
}

// providerEvent sends an event about some attempt of some payment. Mostly
// it is plausible; sometimes the attempt, the provider or the amount is wrong.
func (m *model) providerEvent(rt *rapid.T) {
	m.deliver(rt, m.drawEvent(rt))
}

func (m *model) drawEvent(rt *rapid.T) app.ProviderEvent {
	ids := m.f.env.paymentIDs()
	if len(ids) == 0 {
		rt.Skip("no payment yet")
	}
	d := m.f.get(rapid.SampledFrom(ids).Draw(rt, "payment"))
	e := app.ProviderEvent{
		EventID:     fmt.Sprintf("evt:%d", len(m.events)+1),
		PaymentID:   d.Payment.ID,
		AttemptID:   "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a09", // nobody's attempt
		Provider:    rapid.SampledFrom(providers).Draw(rt, "provider"),
		Status:      rapid.SampledFrom([]string{"PENDING", "SUCCEEDED", "SUCCEEDED", "FAILED"}).Draw(rt, "status"),
		AmountMinor: d.Payment.AmountMinor,
		Currency:    d.Payment.Currency,
	}
	if len(d.Attempts) > 0 && rapid.IntRange(1, 10).Draw(rt, "which attempt") > 1 {
		a := rapid.SampledFrom(d.Attempts).Draw(rt, "attempt")
		e.AttemptID = a.ID
		if rapid.IntRange(1, 10).Draw(rt, "which provider") > 1 {
			e.Provider = a.Provider
		}
	}
	if rapid.IntRange(1, 10).Draw(rt, "which amount") == 1 {
		e.AmountMinor++
	}
	return e
}

func (m *model) deliver(rt *rapid.T, e app.ProviderEvent) {
	seen := slices.ContainsFunc(m.events, func(old app.ProviderEvent) bool { return old.EventID == e.EventID })
	result, err := m.f.svc.ApplyProviderEvent(ctx, e)
	if err != nil {
		rt.Fatalf("provider event: %v", err)
	}
	if seen != (result.Outcome == app.EventDuplicate) || result.Outcome == app.EventInvalid {
		rt.Fatalf("event %s (seen before: %v) was %s", e.EventID, seen, result.Outcome)
	}
	m.events = append(m.events, e)
}

// oldEventAgain is the duplicate and the late arrival: any earlier event,
// sent once more, at any later time.
func (m *model) oldEventAgain(rt *rapid.T) {
	if len(m.events) == 0 {
		rt.Skip("no event yet")
	}
	m.deliver(rt, rapid.SampledFrom(m.events).Draw(rt, "event"))
}

// eventAndCrash cuts the event's transaction off before its commit. The
// event is not remembered as sent: nothing of it may be left.
func (m *model) eventAndCrash(rt *rapid.T) {
	e := m.drawEvent(rt)
	m.f.store.CrashTransaction(1)
	_, err := m.f.svc.ApplyProviderEvent(ctx, e)
	m.f.store.CrashTransaction(0)
	if !errors.Is(err, apptest.ErrCrash) {
		rt.Fatalf("got %v, want the crash", err)
	}
	// The consumer tries again, and now it must not be a duplicate.
	if rapid.Bool().Draw(rt, "redelivered") {
		m.deliver(rt, e)
	}
}

// relay claims rows and either sends them or gives them back. Whatever it
// does, a payment's events must leave in the order of their sequence.
func (m *model) relay(rt *rapid.T) {
	if m.sent == nil {
		m.sent = map[string]int64{}
	}
	token := fmt.Sprintf("00000000-0000-4000-a000-%012d", rapid.IntRange(1, 3).Draw(rt, "relay"))
	rows, err := m.f.env.outbox.ClaimOutbox(ctx, token, rapid.IntRange(1, 5).Draw(rt, "limit"), claimTTL)
	if err != nil {
		rt.Fatalf("claim outbox: %v", err)
	}
	seenPayments := map[string]bool{}
	for _, row := range rows {
		if seenPayments[row.PaymentID] {
			rt.Fatalf("one claim holds two rows of payment %s", row.PaymentID)
		}
		seenPayments[row.PaymentID] = true
		// Only the row after the last one that was sent may come out:
		// nothing earlier, and nothing that skips one. A row that was
		// claimed and not marked comes again; that is "at least once".
		if last := m.sent[row.PaymentID]; row.Sequence != last+1 {
			rt.Fatalf("payment %s: sequence %d was claimed after %d was sent", row.PaymentID, row.Sequence, last)
		}
		switch rapid.SampledFrom([]string{"sent", "sent", "released", "relay dies"}).Draw(rt, "fate") {
		case "sent":
			n, err := m.f.env.outbox.MarkOutboxSent(ctx, token, []int64{row.ID})
			if err != nil || n != 1 {
				rt.Fatalf("mark sent: %d, %v", n, err)
			}
			m.sent[row.PaymentID] = row.Sequence
		case "released":
			if err := m.f.env.outbox.ReleaseOutbox(ctx, token, []int64{row.ID}); err != nil {
				rt.Fatalf("release: %v", err)
			}
		}
	}
}

// check is run after every step.
func (m *model) check(rt *rapid.T) {
	accountStates, transfers := m.f.env.ledger()

	// The ledger on its own: every currency sums to zero, no client
	// account is negative, every balance is the sum of its transfers.
	if problems := ledgerProblems(accountStates, transfers); len(problems) > 0 {
		rt.Fatalf("the ledger is broken: %v", problems)
	}

	kindsOf := map[string][]string{}
	for _, tr := range transfers {
		kindsOf[tr.PaymentID] = append(kindsOf[tr.PaymentID], string(tr.Kind))
	}
	outbox := map[string][]app.OutboxRow{}
	for _, row := range m.f.env.outboxRows() {
		outbox[row.PaymentID] = append(outbox[row.PaymentID], row)
	}

	wantAvailable, wantHeld := map[string]int64{}, map[string]int64{}
	for _, id := range m.f.env.paymentIDs() {
		d := m.f.get(id)
		p := d.Payment
		kinds := kindsOf[id]
		slices.Sort(kinds)

		// At most one attempt is live, at most one succeeded; in fact at
		// most one has not failed.
		notFailed := 0
		for _, a := range d.Attempts {
			if a.State != domain.AttemptFailed {
				notFailed++
			}
		}
		if notFailed > 1 {
			rt.Fatalf("payment %s has %d attempts that are not FAILED:\n%s", id, notFailed, historyText(d))
		}

		// An attempt is given up as "not found at the provider" only
		// after it was unknown for the minimum time.
		for _, a := range d.Attempts {
			if a.State != domain.AttemptFailed || a.FailureCode != domain.CodeNotFoundAtProvider {
				continue
			}
			var becameUnknown, failed time.Time
			for _, h := range d.History {
				switch {
				case !strings.Contains(h.Detail, a.ID):
				case h.Type == "attempt.unknown":
					becameUnknown = h.At
				case h.Type == "attempt.failed":
					failed = h.At
				}
			}
			if becameUnknown.IsZero() || failed.Sub(becameUnknown) < testPolicy().NotFoundAfter {
				rt.Fatalf("payment %s: attempt %s was unknown at %v and given up as not found at %v, sooner than %v:\n%s",
					id, a.ID, becameUnknown, failed, testPolicy().NotFoundAfter, historyText(d))
			}
		}

		// A final state never changes, and neither do its transfers.
		if was, ok := m.finals[id]; ok && (was.state != p.State || !slices.Equal(was.transfers, kinds)) {
			rt.Fatalf("payment %s was %s with transfers %v, now it is %s with %v:\n%s",
				id, was.state, was.transfers, p.State, kinds, historyText(d))
		}
		if p.State.Final() {
			m.finals[id] = finalState{p.State, kinds}
		}
		if p.State.Final() != p.NextActionAt.IsZero() {
			rt.Fatalf("payment %s is %s and scheduled at %v", id, p.State, p.NextActionAt)
		}

		// The transfers are exactly those the state calls for.
		var want []string
		switch {
		case p.Direction == domain.Deposit && p.State == domain.PaymentCompleted:
			want = []string{"DEPOSIT_SETTLE"}
			wantAvailable[p.AccountID] += p.AmountMinor
		case p.Direction == domain.Deposit:
		case p.State == domain.PaymentCompleted:
			want = []string{"WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE"}
			wantAvailable[p.AccountID] -= p.AmountMinor
		case p.State == domain.PaymentFailed:
			want = []string{"WITHDRAWAL_HOLD", "WITHDRAWAL_RELEASE"}
		default: // waiting or in review: the funds are held
			want = []string{"WITHDRAWAL_HOLD"}
			wantAvailable[p.AccountID] -= p.AmountMinor
			wantHeld[p.AccountID] += p.AmountMinor
		}
		if !slices.Equal(kinds, want) {
			rt.Fatalf("payment %s (%s, %s) has transfers %v, want %v:\n%s", id, p.Direction, p.State, kinds, want, historyText(d))
		}
		if p.State == domain.PaymentCompleted && !slices.ContainsFunc(d.Attempts, func(a domain.Attempt) bool { return a.State == domain.AttemptSucceeded }) {
			rt.Fatalf("payment %s is COMPLETED without a succeeded attempt", id)
		}

		// One event per state change: sequences 1..n without a gap, and
		// the last one shows the state the payment is in.
		rows := outbox[id]
		if int64(len(rows)) != p.EventSeq || len(rows) == 0 {
			rt.Fatalf("payment %s has %d outbox rows and event sequence %d", id, len(rows), p.EventSeq)
		}
		for i, row := range rows {
			if row.Sequence != int64(i+1) {
				rt.Fatalf("payment %s: outbox sequences are not 1..n: row %d has %d", id, i+1, row.Sequence)
			}
		}
		var last app.PaymentEvent
		if err := json.Unmarshal(rows[len(rows)-1].Payload, &last); err != nil || last.State != string(p.State) {
			rt.Fatalf("payment %s is %s, its last event is %s (%v)", id, p.State, rows[len(rows)-1].Payload, err)
		}
		// The history has no gaps either.
		for i, h := range d.History {
			if h.Seq != int64(i+1) {
				rt.Fatalf("payment %s: history sequences are not 1..n", id)
			}
		}
	}

	// The ledger against the payments: what each client has is what its
	// payments say it should have.
	for _, account := range accounts {
		b := m.f.balance(account)
		if b.AvailableMinor != wantAvailable[account] || b.HeldMinor != wantHeld[account] {
			rt.Fatalf("%s has %d available and %d held; its payments say %d and %d",
				account, b.AvailableMinor, b.HeldMinor, wantAvailable[account], wantHeld[account])
		}
	}
}
