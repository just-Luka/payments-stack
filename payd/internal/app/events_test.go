package app_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/internal/testkit/schemacheck"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

func TestInvalidProviderEventsAreRefusedAndLeaveNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.live(p.ID)
		before := f.get(p.ID)

		changes := map[string]func(*app.ProviderEvent){
			"no event id":            func(e *app.ProviderEvent) { e.EventID = "" },
			"event id too short":     func(e *app.ProviderEvent) { e.EventID = "a:" },
			"event id too long":      func(e *app.ProviderEvent) { e.EventID = "alpha:" + strings.Repeat("x", 195) },
			"event id with NUL":      func(e *app.ProviderEvent) { e.EventID = "alpha:\x00" },
			"bad provider":           func(e *app.ProviderEvent) { e.Provider = "Alpha" },
			"payment id not a UUID":  func(e *app.ProviderEvent) { e.PaymentID = "pay_1" },
			"attempt id not a UUID":  func(e *app.ProviderEvent) { e.AttemptID = "" },
			"unknown status":         func(e *app.ProviderEvent) { e.Status = "REFUNDED" },
			"status in lower case":   func(e *app.ProviderEvent) { e.Status = "succeeded" },
			"amount of zero":         func(e *app.ProviderEvent) { e.AmountMinor = 0 },
			"negative amount":        func(e *app.ProviderEvent) { e.AmountMinor = -25000 },
			"currency in lower case": func(e *app.ProviderEvent) { e.Currency = "eur" },
			"provider ref too long":  func(e *app.ProviderEvent) { e.ProviderRef = strings.Repeat("r", 129) },
			"failure code with NUL":  func(e *app.ProviderEvent) { e.FailureCode = "a\x00b" },
			"unknown payment":        func(e *app.ProviderEvent) { e.PaymentID = "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11" },
		}
		for name, change := range changes {
			e := f.eventFor(p, a, "SUCCEEDED")
			change(&e)
			for round := 1; round <= 2; round++ {
				// Twice: an invalid event leaves no inbox row behind, so
				// its copy is invalid again, not a duplicate.
				result, err := f.svc.ApplyProviderEvent(ctx, e)
				if err != nil || result.Outcome != app.EventInvalid || result.Reason == "" {
					t.Errorf("%s (round %d): %+v, %v; want invalid with a reason", name, round, result, err)
				}
			}
		}
		if after := f.get(p.ID); after.Payment != before.Payment || !slices.Equal(after.History, before.History) {
			t.Error("an invalid event changed the payment")
		}
		if got := f.metrics.Count("event", "invalid"); got != 2*len(changes) {
			t.Errorf("%d invalid events were counted, want %d", got, 2*len(changes))
		}

		// The valid one still goes through afterwards.
		if got := f.apply(f.eventFor(p, a, "SUCCEEDED")); got != app.EventApplied {
			t.Errorf("the valid event was %s", got)
		}
	})
}

// The schema of the events counts characters, and the consumer checks with
// it. The second check must count the same way, or an event the schema
// allows ends as a dead letter.
func TestProviderEventLengthsAreCountedInCharacters(t *testing.T) {
	const twoBytes = "é"
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.live(p.ID)

		tooLong := map[string]func(*app.ProviderEvent){
			"event id of 201 characters":     func(e *app.ProviderEvent) { e.EventID = "alpha:" + strings.Repeat(twoBytes, 195) },
			"provider ref of 129 characters": func(e *app.ProviderEvent) { e.ProviderRef = strings.Repeat(twoBytes, 129) },
			"failure code of 65 characters":  func(e *app.ProviderEvent) { e.FailureCode = strings.Repeat(twoBytes, 65) },
		}
		for name, change := range tooLong {
			e := f.eventFor(p, a, "PENDING")
			change(&e)
			if result, err := f.svc.ApplyProviderEvent(ctx, e); err != nil || result.Outcome != app.EventInvalid {
				t.Errorf("%s: %+v, %v; want invalid", name, result, err)
			}
		}

		// The longest the schema allows, all of it outside ASCII: twice
		// as many bytes as characters.
		e := f.eventFor(p, a, "FAILED")
		e.EventID = "alpha:" + strings.Repeat(twoBytes, 194)
		e.ProviderRef = strings.Repeat(twoBytes, 128)
		e.FailureCode = strings.Repeat(twoBytes, 64)
		result, err := f.svc.ApplyProviderEvent(ctx, e)
		if err != nil || result.Outcome != app.EventApplied {
			t.Fatalf("the longest valid event: %+v, %v; want applied", result, err)
		}
		var stored domain.Attempt
		for _, attempt := range f.get(p.ID).Attempts {
			if attempt.ID == a.ID {
				stored = attempt
			}
		}
		if stored.ProviderRef != e.ProviderRef || stored.FailureCode != e.FailureCode {
			t.Errorf("stored reference of %d bytes and code of %d bytes, want %d and %d: nothing may be cut",
				len(stored.ProviderRef), len(stored.FailureCode), len(e.ProviderRef), len(e.FailureCode))
		}
		// The inbox holds the long id: the copy is a duplicate.
		if got := f.apply(e); got != app.EventDuplicate {
			t.Errorf("the copy of the event was %s, want duplicate", got)
		}
	})
}

func TestEventForAnAttemptThePaymentDoesNotHave(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 25000)
		f.drain()
		a := f.live(p.ID)

		// A failure for an attempt nobody knows: recorded, counted,
		// and the payment goes on.
		stranger := domain.Attempt{ID: "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a09", Provider: "alpha"}
		if got := f.apply(f.eventFor(p, stranger, "FAILED")); got != app.EventContradiction {
			t.Errorf("failure for an unknown attempt was %s, want contradiction", got)
		}
		f.wantState(p.ID, domain.PaymentProcessing)
		f.wantAttempts(p.ID, "alpha ACCEPTED")

		// The live attempt's id under another provider's name is not
		// that attempt. A success there means money may have moved
		// somewhere the core does not count on: review.
		wrong := a
		wrong.Provider = "bravo"
		if got := f.apply(f.eventFor(p, wrong, "SUCCEEDED")); got != app.EventContradiction {
			t.Errorf("success under another provider's name was %s, want contradiction", got)
		}
		f.wantState(p.ID, domain.PaymentNeedsReview)
		f.wantAttempts(p.ID, "alpha ACCEPTED")
		f.wantTransfers(p.ID)
	})
}

func TestACrashWhileAnEventIsAppliedLeavesItToBeAppliedAgain(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.fund("acc_1", 30000)
		p := f.create(domain.Withdrawal, "acc_1", 20000)
		f.drain()
		e := f.eventFor(p, f.live(p.ID), "SUCCEEDED")
		before := f.get(p.ID)

		f.store.CrashTransaction(1)
		if _, err := f.svc.ApplyProviderEvent(ctx, e); !errors.Is(err, apptest.ErrCrash) {
			t.Fatalf("got %v, want the crash", err)
		}
		// Inbox row, state, transfer, history, outbox: all or nothing.
		if after := f.get(p.ID); after.Payment != before.Payment || !slices.Equal(after.History, before.History) {
			t.Error("the rolled back event changed the payment")
		}
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD")
		if f.metrics.Count("event", "applied") != 1 { // the funding deposit's
			t.Error("an event that was rolled back was counted as applied")
		}

		// The consumer tries again: not a duplicate, applied once.
		if got := f.apply(e); got != app.EventApplied {
			t.Fatalf("the second try was %s", got)
		}
		if got := f.apply(e); got != app.EventDuplicate {
			t.Fatalf("the third try was %s", got)
		}
		f.wantState(p.ID, domain.PaymentCompleted)
		f.wantTransfers(p.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE")
	})
}

func TestEventIDsAreSharedByAllPayments(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		p := f.create(domain.Deposit, "acc_1", 100)
		q := f.create(domain.Deposit, "acc_2", 200)
		f.drain()
		first := f.eventFor(p, f.live(p.ID), "SUCCEEDED")
		second := f.eventFor(q, f.live(q.ID), "SUCCEEDED")
		second.EventID = first.EventID // a provider that reuses an id
		if got := f.apply(first); got != app.EventApplied {
			t.Fatalf("the first event was %s", got)
		}
		if got := f.apply(second); got != app.EventDuplicate {
			t.Fatalf("the event with a used id was %s, want duplicate", got)
		}
		f.wantState(q.ID, domain.PaymentProcessing)
	})
}

// The outbox payload is the public contract. This compares it with the
// example file the consumers' tests read.
func TestPaymentEventHasTheFieldsOfTheSharedExample(t *testing.T) {
	raw, err := os.ReadFile("../../../api/events/examples/payment-event.completed.json")
	if err != nil {
		t.Fatal(err)
	}
	var example map[string]any
	if err := json.Unmarshal(raw, &example); err != nil {
		t.Fatal(err)
	}

	f := newFixture(t, newMemoryEnv(t))
	p := f.create(domain.Deposit, "acc_1001", 25000)
	f.drain()
	f.apply(f.eventFor(p, f.live(p.ID), "SUCCEEDED"))

	d := f.get(p.ID)
	if d.Payment.State != domain.PaymentCompleted {
		t.Fatalf("the payment is %s", d.Payment.State)
	}
	rows := f.publishedRows()
	if len(rows) != 3 {
		t.Fatalf("%d events were published, want 3", len(rows))
	}
	payload := rows[2].Payload

	var got map[string]any
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	for key, want := range example {
		value, ok := got[key]
		if !ok {
			t.Errorf("the event has no %q", key)
			continue
		}
		if fmt.Sprintf("%T", value) != fmt.Sprintf("%T", want) {
			t.Errorf("%q is a %T, the example has a %T", key, value, want)
		}
		switch key {
		case "event_id", "payment_id", "occurred_at":
			// differ by nature
		default:
			if fmt.Sprint(value) != fmt.Sprint(want) {
				t.Errorf("%q is %v, the example has %v", key, value, want)
			}
		}
	}
	for key := range got {
		if _, ok := example[key]; !ok {
			t.Errorf("the event has %q, the example does not", key)
		}
	}
	// A whole number of minor units must be written without fraction or exponent.
	if !strings.Contains(string(payload), `"amount_minor":25000,`) {
		t.Errorf("amount_minor is not a plain integer: %s", payload)
	}
}

// Every event the service puts into its outbox, on every way a payment
// can end, satisfies the schema that the consumers of the topic rely on.
func TestEveryPublishedEventSatisfiesTheSchema(t *testing.T) {
	schema, err := os.ReadFile("../../../api/events/payment-event.v1.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	everywhere(t, func(t *testing.T, f *fixture) {
		// A deposit that completes.
		f.fund("acc_1", 9000)
		// A withdrawal that completes.
		paid := f.create(domain.Withdrawal, "acc_1", 1000)
		f.drain()
		f.apply(f.eventFor(paid, f.live(paid.ID), "SUCCEEDED"))
		// A withdrawal that fails at once, and one the risk check refuses.
		f.gateway.ScriptInitiate("alpha", apptest.DeclinedFinal("card_declined"))
		declined := f.create(domain.Withdrawal, "acc_1", 1000)
		f.drain()
		f.risk.decision = app.RiskDecision{Allowed: false, Reason: "test"}
		refused := f.create(domain.Deposit, "acc_1", 1000)
		f.drain()
		f.risk.decision = app.RiskDecision{Allowed: true, Reason: "test"}
		// A deposit that ends with a person: the provider names another amount.
		odd := f.create(domain.Deposit, "acc_1", 1000)
		f.drain()
		wrong := f.eventFor(odd, f.live(odd.ID), "SUCCEEDED")
		wrong.AmountMinor++
		f.apply(wrong)
		// And one nobody answers for until its deadline.
		late := f.create(domain.Deposit, "acc_1", 1000)
		f.env.pass(testPolicy().PaymentDeadline)
		f.drain()

		f.wantState(paid.ID, domain.PaymentCompleted)
		f.wantState(declined.ID, domain.PaymentFailed)
		f.wantState(refused.ID, domain.PaymentFailed)
		f.wantState(odd.ID, domain.PaymentNeedsReview)
		f.wantState(late.ID, domain.PaymentNeedsReview)

		rows := f.publishedRows()
		types := map[string]int{}
		for _, row := range rows {
			if err := schemacheck.Validate(schema, row.Payload); err != nil {
				t.Errorf("%s\ndoes not satisfy the schema: %v", row.Payload, err)
			}
			var e app.PaymentEvent
			if err := json.Unmarshal(row.Payload, &e); err != nil {
				t.Fatal(err)
			}
			types[e.Type]++
		}
		for _, eventType := range []string{domain.TypeCreated, domain.TypeProcessing, domain.TypeCompleted, domain.TypeFailed, domain.TypeNeedsReview} {
			if types[eventType] == 0 {
				t.Errorf("no %s event was published; %d events of types %v", eventType, len(rows), types)
			}
		}
	})
}

func TestRandomIDsAreVersion4UUIDs(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := app.RandomIDs{}.NewID()
		normal, ok := domain.NormaliseUUID(id)
		if !ok || normal != id || id[14] != '4' || !strings.ContainsRune("89ab", rune(id[19])) {
			t.Fatalf("%q is not a version 4 UUID in lower case", id)
		}
		if seen[id] {
			t.Fatalf("%q came twice", id)
		}
		seen[id] = true
	}
}

func TestNewRefusesAConfigurationThatCannotWork(t *testing.T) {
	routes, err := domain.ParseRoutes([]byte(testRoutes))
	if err != nil {
		t.Fatal(err)
	}
	store := newMemoryEnv(t).store
	good := app.Config{Store: store, Gateway: apptest.NewGateway(), Routes: routes}
	if _, err := app.New(good); err != nil {
		t.Fatalf("the smallest configuration was refused: %v", err)
	}
	bad := map[string]func(*app.Config){
		"no store":                      func(c *app.Config) { c.Store = nil },
		"no gateway":                    func(c *app.Config) { c.Gateway = nil },
		"no routes":                     func(c *app.Config) { c.Routes = domain.Routes{} },
		"a broken policy":               func(c *app.Config) { c.Policy = domain.Policy{MaxInitiateTries: 1} },
		"a claim no longer than a call": func(c *app.Config) { c.ClaimTTL, c.CallTimeout = time.Second, time.Second },
	}
	for name, change := range bad {
		c := good
		change(&c)
		if _, err := app.New(c); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
