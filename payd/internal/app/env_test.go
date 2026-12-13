package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/adapters/memstore"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// The scenarios of this package run against every environment in
// environments: always the store in memory, and with the build tag
// "integration" also PostgreSQL. One scenario, written once, so proves
// the rule and proves that the real database keeps it.

// env is one empty store and what a test needs around it.
type env struct {
	store  app.PaymentStore
	outbox app.Outbox
	// pass lets time go by for everything the store has scheduled:
	// next actions, deadlines and claims.
	pass func(d time.Duration)
	// ledger returns every account and every transfer.
	ledger func() ([]ledger.AccountState, []ledger.TransferState)
	// paymentIDs returns the id of every payment.
	paymentIDs func() []string
	// outboxRows returns every row of the outbox, sent or not, oldest first.
	outboxRows func() []app.OutboxRow
	// reset empties the store.
	reset func()
}

type environment struct {
	name string
	make func(t testing.TB) *env
	// propertyChecks is how many cases the property test runs here; 0
	// leaves it to rapid (100, or the flag -rapid.checks).
	propertyChecks int
}

var environments = []environment{{name: "memory", make: newMemoryEnv}}

func newMemoryEnv(testing.TB) *env {
	clock := apptest.NewClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	e := &env{pass: clock.Advance}
	var store *memstore.Store
	e.reset = func() {
		store = memstore.New(clock)
		e.store, e.outbox = store, store
	}
	e.reset()
	e.ledger = func() ([]ledger.AccountState, []ledger.TransferState) {
		d := store.Dump()
		return d.Accounts, d.Transfers
	}
	e.outboxRows = func() []app.OutboxRow {
		var rows []app.OutboxRow
		for _, row := range store.Dump().Outbox {
			rows = append(rows, row.OutboxRow)
		}
		return rows
	}
	e.paymentIDs = func() []string {
		var ids []string
		for _, p := range store.Dump().Payments {
			ids = append(ids, p.ID)
		}
		return ids
	}
	return e
}

// everywhere runs a scenario against every environment.
func everywhere(t *testing.T, scenario func(t *testing.T, f *fixture)) {
	t.Helper()
	for _, environment := range environments {
		t.Run(environment.name, func(t *testing.T) {
			scenario(t, newFixture(t, environment.make(t)))
		})
	}
}

const testRoutes = `{
  "version": "t1",
  "routes": [
    {"method": "CARD", "currency": "EUR", "providers": ["alpha", "bravo"]},
    {"method": "CARD", "currency": "USD", "providers": ["alpha"]},
    {"method": "BANK_TRANSFER", "currency": "EUR", "providers": ["bravo", "alpha"]}
  ]
}`

// testPolicy is the default policy with fewer tries, so that tests of
// "retries used up" stay short.
func testPolicy() domain.Policy {
	p := domain.DefaultPolicy()
	p.MaxInitiateTries = 3
	return p
}

const claimTTL = time.Minute

// tester is what the fixture needs of a test. A *testing.T and a
// *rapid.T both have it.
type tester interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

// fixture is a service on an environment, with a scripted gateway.
type fixture struct {
	t       tester
	env     *env
	store   *apptest.CrashingStore
	gateway *apptest.Gateway
	metrics *apptest.Metrics
	risk    *scriptedRisk
	routes  domain.Routes
	svc     *app.Service
	keys    int
	events  int
}

// scriptedRisk answers as told; by default it allows.
type scriptedRisk struct {
	decision app.RiskDecision
	err      error
	calls    atomic.Int32
}

func (r *scriptedRisk) Check(context.Context, domain.Payment) (app.RiskDecision, error) {
	r.calls.Add(1)
	return r.decision, r.err
}

func newFixture(t tester, e *env) *fixture {
	t.Helper()
	routes, err := domain.ParseRoutes([]byte(testRoutes))
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{
		t:       t,
		env:     e,
		store:   &apptest.CrashingStore{PaymentStore: e.store},
		gateway: apptest.NewGateway(),
		metrics: apptest.NewMetrics(),
		risk:    &scriptedRisk{decision: app.RiskDecision{Allowed: true, Reason: "test"}},
	}
	f.routes = routes
	f.svc = f.service(nil)
	return f
}

// service builds one more service on the fixture's store and gateway: a
// second worker. tune may change its configuration.
func (f *fixture) service(tune func(*app.Config)) *app.Service {
	f.t.Helper()
	cfg := app.Config{
		Store:    f.store,
		Outbox:   f.env.outbox,
		Gateway:  f.gateway,
		Routes:   f.routes,
		Risk:     f.risk,
		Policy:   testPolicy(),
		Metrics:  f.metrics,
		Jitter:   func() float64 { return 0.5 },
		ClaimTTL: claimTTL,
	}
	if tune != nil {
		tune(&cfg)
	}
	svc, err := app.New(cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	return svc
}

var ctx = context.Background()

func (f *fixture) request(direction domain.Direction, account string, amount int64) app.CreateRequest {
	f.keys++
	return app.CreateRequest{
		IdempotencyKey:  fmt.Sprintf("key-%s-%d", account, f.keys),
		AccountID:       account,
		Direction:       direction,
		AmountMinor:     amount,
		Currency:        "EUR",
		Method:          domain.Card,
		InstrumentToken: "tok_ok_0123456789",
	}
}

// create stores a payment and fails the test if that fails.
func (f *fixture) create(direction domain.Direction, account string, amount int64) domain.Payment {
	f.t.Helper()
	result, err := f.svc.CreatePayment(ctx, f.request(direction, account, amount))
	if err != nil {
		f.t.Fatalf("create %s of %d for %s: %v", direction, amount, account, err)
	}
	return result.Payment
}

// advance runs the saga runner's step once.
func (f *fixture) advance() app.Advance {
	f.t.Helper()
	out, err := f.svc.AdvancePayment(ctx)
	if err != nil {
		f.t.Fatalf("advance: %v", err)
	}
	return out
}

// drain runs the saga runner until nothing is due.
func (f *fixture) drain() {
	f.t.Helper()
	for i := 0; i < 100; i++ {
		if !f.advance().Claimed {
			return
		}
	}
	f.t.Fatal("the saga runner never runs out of due payments")
}

func (f *fixture) get(id string) app.PaymentDetails {
	f.t.Helper()
	d, err := f.svc.GetPayment(ctx, id)
	if err != nil {
		f.t.Fatalf("get payment %s: %v", id, err)
	}
	return d
}

// live returns the payment's live attempt.
func (f *fixture) live(id string) domain.Attempt {
	f.t.Helper()
	a, ok := domain.LiveAttempt(f.get(id).Attempts)
	if !ok {
		f.t.Fatalf("payment %s has no live attempt", id)
	}
	return a
}

// eventFor builds a provider event about an attempt, with a new event id.
func (f *fixture) eventFor(p domain.Payment, a domain.Attempt, status string) app.ProviderEvent {
	f.events++
	e := app.ProviderEvent{
		EventID:     fmt.Sprintf("%s:evt_%d", a.Provider, f.events),
		Provider:    a.Provider,
		AttemptID:   a.ID,
		PaymentID:   p.ID,
		ProviderRef: "ref-" + a.ID,
		Status:      status,
		AmountMinor: p.AmountMinor,
		Currency:    p.Currency,
	}
	if status == "FAILED" {
		e.FailureCode = "card_declined"
	}
	return e
}

// apply feeds a provider event in and returns its outcome.
func (f *fixture) apply(e app.ProviderEvent) string {
	f.t.Helper()
	result, err := f.svc.ApplyProviderEvent(ctx, e)
	if err != nil {
		f.t.Fatalf("provider event %s: %v", e.EventID, err)
	}
	return result.Outcome
}

// fund gives an account money: a deposit that the provider confirms.
func (f *fixture) fund(account string, amount int64) {
	f.t.Helper()
	p := f.create(domain.Deposit, account, amount)
	f.drain()
	if got := f.apply(f.eventFor(p, f.live(p.ID), "SUCCEEDED")); got != app.EventApplied {
		f.t.Fatalf("funding %s: the success event was %s", account, got)
	}
	f.wantState(p.ID, domain.PaymentCompleted)
}

func (f *fixture) wantState(id string, want domain.PaymentState) app.PaymentDetails {
	f.t.Helper()
	d := f.get(id)
	if d.Payment.State != want {
		f.t.Fatalf("payment %s is %s, want %s\nhistory:\n%s", id, d.Payment.State, want, historyText(d))
	}
	return d
}

// wantAttempts checks the payment's attempts: "provider STATE" each.
func (f *fixture) wantAttempts(id string, want ...string) []domain.Attempt {
	f.t.Helper()
	d := f.get(id)
	var got []string
	for _, a := range d.Attempts {
		got = append(got, a.Provider+" "+string(a.State))
	}
	if !slices.Equal(got, want) {
		f.t.Fatalf("payment %s has attempts %v, want %v\nhistory:\n%s", id, got, want, historyText(d))
	}
	return d.Attempts
}

func historyText(d app.PaymentDetails) string {
	text := ""
	for _, h := range d.History {
		text += fmt.Sprintf("  %d %s: %s\n", h.Seq, h.Type, h.Detail)
	}
	return text
}

// balance returns what an account has in EUR; zero if it has nothing.
func (f *fixture) balance(account string) ledger.Balance {
	f.t.Helper()
	balances, err := f.svc.GetBalances(ctx, account)
	if errors.Is(err, app.ErrNotFound) {
		return ledger.Balance{Currency: "EUR"}
	}
	if err != nil {
		f.t.Fatalf("balances of %s: %v", account, err)
	}
	for _, b := range balances {
		if b.Currency == "EUR" {
			return b
		}
	}
	return ledger.Balance{Currency: "EUR"}
}

func (f *fixture) wantBalance(account string, available, held int64) {
	f.t.Helper()
	if b := f.balance(account); b.AvailableMinor != available || b.HeldMinor != held {
		f.t.Fatalf("%s has %d available and %d held, want %d and %d", account, b.AvailableMinor, b.HeldMinor, available, held)
	}
}

// transfers returns the kinds of the payment's ledger transfers, sorted.
func (f *fixture) transfers(paymentID string) []string {
	_, all := f.env.ledger()
	var kinds []string
	for _, tr := range all {
		if tr.PaymentID == paymentID {
			kinds = append(kinds, string(tr.Kind))
		}
	}
	slices.Sort(kinds)
	return kinds
}

func (f *fixture) wantTransfers(paymentID string, want ...string) {
	f.t.Helper()
	slices.Sort(want)
	if got := f.transfers(paymentID); !slices.Equal(got, want) {
		f.t.Fatalf("payment %s has transfers %v, want %v", paymentID, got, want)
	}
	f.wantLedgerSound()
}

// wantLedgerSound checks what must hold for the ledger at every moment.
func (f *fixture) wantLedgerSound() {
	f.t.Helper()
	accounts, transfers := f.env.ledger()
	if problems := ledgerProblems(accounts, transfers); len(problems) > 0 {
		f.t.Fatalf("the ledger is broken: %v", problems)
	}
}

// ledgerProblems checks the ledger's own rules: every currency sums to
// zero, no client account is negative, and every balance is the sum of
// the account's transfers.
func ledgerProblems(accounts []ledger.AccountState, transfers []ledger.TransferState) []string {
	var problems []string
	sums := map[string]int64{}
	fromTransfers := map[int64]int64{}
	for _, tr := range transfers {
		fromTransfers[tr.From] -= tr.AmountMinor
		fromTransfers[tr.To] += tr.AmountMinor
	}
	for _, a := range accounts {
		sums[a.Ref.Currency] += a.BalanceMinor
		if a.Ref.OwnerType == ledger.OwnerClient && a.BalanceMinor < 0 {
			problems = append(problems, fmt.Sprintf("client account %+v is at %d", a.Ref, a.BalanceMinor))
		}
		if a.BalanceMinor != fromTransfers[a.ID] {
			problems = append(problems, fmt.Sprintf("account %+v is at %d, its transfers sum to %d", a.Ref, a.BalanceMinor, fromTransfers[a.ID]))
		}
	}
	for currency, sum := range sums {
		if sum != 0 {
			problems = append(problems, fmt.Sprintf("the balances in %s sum to %d", currency, sum))
		}
	}
	return problems
}

// publishedRows takes every row of the outbox the way a relay would:
// claim, "send", mark as sent, until nothing is left. It returns the rows
// in the order they left.
func (f *fixture) publishedRows() []app.OutboxRow {
	f.t.Helper()
	var out []app.OutboxRow
	for round := 0; round < 1000; round++ {
		token := fmt.Sprintf("00000000-0000-4000-9000-%012d", round)
		rows, err := f.env.outbox.ClaimOutbox(ctx, token, 100, time.Minute)
		if err != nil {
			f.t.Fatalf("claim outbox: %v", err)
		}
		if len(rows) == 0 {
			return out
		}
		var ids []int64
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		out = append(out, rows...)
		if _, err := f.env.outbox.MarkOutboxSent(ctx, token, ids); err != nil {
			f.t.Fatalf("mark outbox sent: %v", err)
		}
	}
	f.t.Fatal("the outbox never empties")
	return nil
}

// published empties the outbox and returns the events in the order they left.
func (f *fixture) published() []app.PaymentEvent {
	f.t.Helper()
	var out []app.PaymentEvent
	for _, row := range f.publishedRows() {
		var e app.PaymentEvent
		if err := json.Unmarshal(row.Payload, &e); err != nil {
			f.t.Fatalf("outbox payload is not JSON: %v\n%s", err, row.Payload)
		}
		if e.EventID != row.EventID || e.PaymentID != row.PaymentID || e.Sequence != row.Sequence {
			f.t.Fatalf("outbox row %d does not match its payload %s", row.ID, row.Payload)
		}
		out = append(out, e)
	}
	return out
}

// publishedFor returns "sequence type" for each published event of one payment.
func (f *fixture) publishedFor(paymentID string) []string {
	f.t.Helper()
	var out []string
	for _, e := range f.published() {
		if e.PaymentID == paymentID {
			out = append(out, fmt.Sprintf("%d %s", e.Sequence, e.Type))
		}
	}
	return out
}

func historyTypes(d app.PaymentDetails) []string {
	var types []string
	for _, h := range d.History {
		types = append(types, h.Type)
	}
	return types
}
