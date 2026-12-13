// Package providertest holds the tests that every provider adapter must
// pass. Each adapter's own test runs them against the simulator, so the
// two adapters are held to the same list. Only tests import this package.
package providertest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

// The secrets the simulator signs with in these tests.
const (
	AlphaSecret = "alpha-test-secret-0123456789"
	BravoSecret = "bravo-test-secret-0123456789"
)

// Ids used by the tests.
const (
	PaymentID = "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11"
	AttemptID = "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01"
	OtherID   = "a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03"
)

// Factory builds the adapter under test for a simulator.
type Factory func(t *testing.T, s *sim.Server) provider.Provider

// Simulator starts a simulator whose webhooks go to a receiver that
// acknowledges them all. The deliveries are read from the simulator.
func Simulator(t *testing.T, cfg sim.Config) *sim.Server {
	t.Helper()
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(receiver.Close)

	cfg.AlphaSecret, cfg.BravoSecret = AlphaSecret, BravoSecret
	cfg.WebhookURL = receiver.URL + "/webhooks"
	if cfg.StepDelay == 0 {
		cfg.StepDelay = time.Millisecond
	}
	s, err := sim.Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

// Idle waits until the simulator has sent every webhook.
func Idle(t *testing.T, s *sim.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.WaitIdle(ctx); err != nil {
		t.Fatalf("the simulator did not become idle: %v", err)
	}
}

// Request returns a valid start request with the given token.
func Request(token string) provider.InitiateRequest {
	return provider.InitiateRequest{
		AttemptID:       AttemptID,
		PaymentID:       PaymentID,
		Direction:       provider.Deposit,
		AmountMinor:     25000,
		Currency:        "EUR",
		Method:          provider.Card,
		InstrumentToken: token + "test",
	}
}

// expectation is what one scenario must look like through an adapter.
type expectation struct {
	// initiate is "accepted", "declined", "not_taken" or "unknown".
	initiate   string
	code       string // decline code
	retryable  bool   // retryable elsewhere
	final      provider.AttemptStatus
	finalCode  string
	webhooks   []provider.AttemptStatus // in the order of delivery
	otherMoney bool                     // the webhook reports another amount
}

func accepted(final provider.AttemptStatus, webhooks ...provider.AttemptStatus) expectation {
	return expectation{initiate: "accepted", final: final, webhooks: webhooks}
}

var plain = accepted(provider.Succeeded, provider.Succeeded)

// scenarios is the table of the architecture document, as seen through
// the gateway. Where the providers differ, bravo has its own entry.
var scenarios = map[string]map[string]expectation{
	sim.TokenOK: {"": plain},
	sim.TokenDecline: {"": {
		initiate: "declined", code: provider.CodeInsufficientFunds, retryable: false,
		final: provider.Failed, finalCode: provider.CodeInsufficientFunds,
	}},
	sim.TokenUnsupported: {
		sim.Alpha: {
			initiate: "declined", code: provider.CodeUnsupportedInstrument, retryable: true,
			final: provider.Failed, finalCode: provider.CodeUnsupportedInstrument,
		},
		sim.Bravo: plain,
	},
	sim.TokenDown: {
		sim.Alpha: {initiate: "not_taken", final: provider.NotFound},
		sim.Bravo: plain,
	},
	sim.TokenHang:  {"": {initiate: "unknown", final: provider.Succeeded}},
	sim.TokenDup:   {"": accepted(provider.Succeeded, provider.Succeeded, provider.Succeeded, provider.Succeeded)},
	sim.TokenOrder: {"": accepted(provider.Succeeded, provider.Succeeded, provider.Pending)},
	sim.TokenLateFail: {"": {
		initiate: "accepted", final: provider.Failed, finalCode: provider.CodeProviderError,
		webhooks: []provider.AttemptStatus{provider.Succeeded, provider.Failed},
	}},
	sim.TokenSilent: {"": accepted(provider.Succeeded)},
	sim.TokenStuck:  {"": accepted(provider.Pending)},
	sim.TokenAmount: {"": {
		initiate: "accepted", final: provider.Succeeded,
		webhooks: []provider.AttemptStatus{provider.Succeeded}, otherMoney: true,
	}},
	// A token without a known prefix: the simulator declines it.
	"tok_typo_": {"": {
		initiate: "declined", code: provider.CodeInvalidInstrument, retryable: false,
		final: provider.Failed, finalCode: provider.CodeInvalidInstrument,
	}},
}

// Scenarios runs every scenario of the simulator through the adapter and
// checks what Initiate returns, what Status returns once the simulator is
// done, and what ParseWebhook makes of each webhook.
func Scenarios(t *testing.T, newProvider Factory) {
	for token, perProvider := range scenarios {
		t.Run(token, func(t *testing.T) {
			// Long enough that the hanging call always runs into the
			// caller's time limit below.
			s := Simulator(t, sim.Config{HangDuration: 30 * time.Second})
			p := newProvider(t, s)
			want, ok := perProvider[p.Name()]
			if !ok {
				want = perProvider[""]
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if want.initiate == "unknown" {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
			}
			defer cancel()
			req := Request(token)
			result, err := p.Initiate(ctx, req)

			switch want.initiate {
			case "accepted":
				if err != nil || !result.Accepted || result.ProviderRef == "" || result.DeclineCode != "" || result.RetryableElsewhere {
					t.Fatalf("Initiate() = %+v, %v; want accepted with a reference", result, err)
				}
			case "declined":
				if err != nil || result.Accepted || result.DeclineCode != want.code || result.RetryableElsewhere != want.retryable {
					t.Fatalf("Initiate() = %+v, %v; want declined with %s, retryable elsewhere %v", result, err, want.code, want.retryable)
				}
			case "not_taken":
				if !errors.Is(err, provider.ErrNotTaken) {
					t.Fatalf("Initiate() error = %v, want ErrNotTaken", err)
				}
			case "unknown":
				if !errors.Is(err, provider.ErrUnknown) || errors.Is(err, provider.ErrNotTaken) {
					t.Fatalf("Initiate() error = %v, want ErrUnknown", err)
				}
			}

			Idle(t, s)
			status, err := p.Status(context.Background(), req.AttemptID)
			if err != nil {
				t.Fatalf("Status() error = %v", err)
			}
			if status.Status != want.final || status.FailureCode != want.finalCode {
				t.Errorf("Status() = %+v, want %s with code %q", status, want.final, want.finalCode)
			}
			if want.final != provider.NotFound && status.ProviderRef == "" {
				t.Error("Status() has no provider reference")
			}
			if want.initiate == "accepted" && status.ProviderRef != result.ProviderRef {
				t.Errorf("Status() reference = %q, Initiate() gave %q", status.ProviderRef, result.ProviderRef)
			}

			deliveries := s.Deliveries()
			if len(deliveries) != len(want.webhooks) {
				t.Fatalf("the simulator sent %d webhooks, want %d", len(deliveries), len(want.webhooks))
			}
			for i, d := range deliveries {
				event, err := p.ParseWebhook(d.Header, d.Body, time.Now())
				if err != nil {
					t.Fatalf("webhook %d: ParseWebhook() error = %v", i, err)
				}
				if err := event.Validate(p.Name()); err != nil {
					t.Fatalf("webhook %d: %v", i, err)
				}
				wantAmount := req.AmountMinor
				if want.otherMoney {
					wantAmount++
				}
				wantCode := ""
				if want.webhooks[i] == provider.Failed {
					wantCode = want.finalCode
				}
				if event.ID != d.EventID || event.AttemptID != req.AttemptID || event.PaymentID != req.PaymentID ||
					event.ProviderRef != result.ProviderRef || event.Status != want.webhooks[i] || event.FailureCode != wantCode ||
					event.AmountMinor != wantAmount || event.Currency != req.Currency {
					t.Errorf("webhook %d = %+v, want status %s, code %q, amount %d", i, event, want.webhooks[i], wantCode, wantAmount)
				}
				if age := time.Since(event.OccurredAt); age < -time.Second || age > time.Minute {
					t.Errorf("webhook %d occurred at %s, which is not about now", i, event.OccurredAt)
				}
			}
		})
	}
}

// Idempotency checks that two starts with one attempt id, also at the
// same moment, start one payment at the provider.
func Idempotency(t *testing.T, newProvider Factory) {
	s := Simulator(t, sim.Config{})
	p := newProvider(t, s)

	const copies = 8
	refs := make([]string, copies)
	var wg sync.WaitGroup
	for i := range copies {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := p.Initiate(context.Background(), Request(sim.TokenOK))
			if err != nil || !result.Accepted {
				t.Errorf("Initiate() = %+v, %v", result, err)
				return
			}
			refs[i] = result.ProviderRef
		}()
	}
	wg.Wait()
	Idle(t, s)
	again, err := p.Initiate(context.Background(), Request(sim.TokenOK))
	if err != nil || !again.Accepted {
		t.Fatalf("Initiate() after the payment was done = %+v, %v", again, err)
	}
	Idle(t, s)

	for _, ref := range refs {
		if ref == "" || ref != again.ProviderRef {
			t.Fatalf("one attempt id got different references: %v and %q", refs, again.ProviderRef)
		}
	}
	if n := len(s.Deliveries()); n != 1 {
		t.Errorf("the simulator sent %d webhooks, want 1: one payment was started", n)
	}
}

// Withdrawal checks that a withdrawal starts a payout at the provider,
// for the amount and the currency of the request.
func Withdrawal(t *testing.T, newProvider Factory) {
	s := Simulator(t, sim.Config{})
	p := newProvider(t, s)
	req := Request(sim.TokenStuck)
	req.Direction, req.AmountMinor, req.Currency, req.Method = provider.Withdrawal, 120007, "USD", provider.BankTransfer
	result, err := p.Initiate(context.Background(), req)
	if err != nil || !result.Accepted {
		t.Fatalf("Initiate() = %+v, %v", result, err)
	}
	held, ok := s.Lookup(p.Name(), req.AttemptID)
	if !ok {
		t.Fatal("the simulator does not know the attempt")
	}
	if held.Kind != "payout" || held.AmountMinor != 120007 || held.Currency != "USD" || held.PaymentID != req.PaymentID ||
		held.Token != req.InstrumentToken || held.Ref != result.ProviderRef {
		t.Errorf("the simulator holds %+v", held)
	}
}

// Signer makes the signature headers of a webhook as the provider does.
// Each adapter's test brings its own, written from the provider's
// documentation and not shared with the code under test.
type Signer func(secret string, body []byte, at time.Time) http.Header

// Signatures checks ParseWebhook's signature rules with a valid webhook
// body: only a signature made with the provider's secret, over this body,
// at about this time, is accepted.
func Signatures(t *testing.T, newProvider Factory, secret string, sign Signer, validBody []byte) {
	s := Simulator(t, sim.Config{})
	p := newProvider(t, s)
	now := time.Date(2026, 12, 1, 9, 15, 3, 0, time.UTC)

	if _, err := p.ParseWebhook(sign(secret, validBody, now), validBody, now); err != nil {
		t.Fatalf("a valid webhook: ParseWebhook() error = %v", err)
	}
	accepted := []struct {
		name string
		at   time.Time
	}{
		{"signed four minutes ago", now.Add(-4 * time.Minute)},
		{"signed exactly five minutes ago", now.Add(-5 * time.Minute)},
		{"signed by a clock four minutes ahead", now.Add(4 * time.Minute)},
	}
	for _, tt := range accepted {
		if _, err := p.ParseWebhook(sign(secret, validBody, tt.at), validBody, now); err != nil {
			t.Errorf("%s: ParseWebhook() error = %v", tt.name, err)
		}
	}

	valid := sign(secret, validBody, now)
	altered := append([]byte(nil), validBody...)
	altered[len(altered)/2] ^= 1
	refused := []struct {
		name   string
		header http.Header
		body   []byte
	}{
		{"wrong secret", sign(secret+"x", validBody, now), validBody},
		{"the other provider's secret", sign(otherSecret(secret), validBody, now), validBody},
		{"no signature headers", http.Header{}, validBody},
		{"altered body", valid, altered},
		{"body with a byte added", valid, append(append([]byte(nil), validBody...), ' ')},
		{"empty body", valid, nil},
		{"stale: signed five minutes and a second ago", sign(secret, validBody, now.Add(-5*time.Minute-time.Second)), validBody},
		{"replay: signed yesterday", sign(secret, validBody, now.Add(-24*time.Hour)), validBody},
		{"signed by a clock six minutes ahead", sign(secret, validBody, now.Add(6*time.Minute)), validBody},
		{"signature for another body", sign(secret, []byte(`{"id":"evt_other"}`), now), validBody},
	}
	for name, header := range mangled(valid) {
		refused = append(refused, struct {
			name   string
			header http.Header
			body   []byte
		}{name, header, validBody})
	}
	for _, tt := range refused {
		_, err := p.ParseWebhook(tt.header, tt.body, now)
		if !errors.Is(err, provider.ErrBadSignature) {
			t.Errorf("%s: ParseWebhook() error = %v, want ErrBadSignature", tt.name, err)
		}
	}
}

func otherSecret(secret string) string {
	if secret == AlphaSecret {
		return BravoSecret
	}
	return AlphaSecret
}

// mangled returns broken variants of valid signature headers: each header
// removed, doubled, emptied, cut short and with one character changed.
func mangled(valid http.Header) map[string]http.Header {
	out := map[string]http.Header{}
	for name, values := range valid {
		value := values[0]
		variants := map[string][]string{
			"missing":         nil,
			"sent twice":      {value, value},
			"empty":           {""},
			"cut short":       {value[:len(value)-2]},
			"last char other": {value[:len(value)-1] + flip(value[len(value)-1])},
			"with a space":    {value + " "},
			"not the format":  {"hello"},
		}
		for what, replacement := range variants {
			h := valid.Clone()
			if replacement == nil {
				h.Del(name)
			} else {
				h[name] = replacement
			}
			out[name+" "+what] = h
		}
	}
	return out
}

func flip(c byte) string {
	if c == '0' {
		return "1"
	}
	return "0"
}

// InvalidBodies checks that a body which cannot be understood is refused
// with ErrInvalidWebhook, but only after its signature passed. broken
// maps a name to a body.
func InvalidBodies(t *testing.T, newProvider Factory, secret string, sign Signer, broken map[string]string) {
	s := Simulator(t, sim.Config{})
	p := newProvider(t, s)
	now := time.Date(2026, 12, 1, 9, 15, 3, 0, time.UTC)
	for name, body := range broken {
		event, err := p.ParseWebhook(sign(secret, []byte(body), now), []byte(body), now)
		if err == nil {
			err = event.Validate(p.Name())
		}
		if !errors.Is(err, provider.ErrInvalidWebhook) {
			t.Errorf("%s: error = %v, want ErrInvalidWebhook", name, err)
		}
		// The same body without a valid signature is a signature failure:
		// nothing about the body is said to an unknown sender.
		if _, err := p.ParseWebhook(sign(secret+"x", []byte(body), now), []byte(body), now); !errors.Is(err, provider.ErrBadSignature) {
			t.Errorf("%s with a wrong signature: error = %v, want ErrBadSignature", name, err)
		}
	}
}

// Answers checks that the adapter reads answers it does not understand
// as an unknown outcome, for Initiate and for Status. cases maps a name to
// a handler that gives such an answer; the simulator gives none of them.
func Answers(t *testing.T, newAdapter func(t *testing.T, baseURL string) provider.Provider, cases map[string]http.HandlerFunc) {
	for name, handler := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(handler)
			defer srv.Close()
			p := newAdapter(t, srv.URL)
			if result, err := p.Initiate(context.Background(), Request(sim.TokenOK)); !errors.Is(err, provider.ErrUnknown) {
				t.Errorf("Initiate() = %+v, %v; want ErrUnknown", result, err)
			}
			if result, err := p.Status(context.Background(), AttemptID); !errors.Is(err, provider.ErrUnknown) {
				t.Errorf("Status() = %+v, %v; want ErrUnknown", result, err)
			}
		})
	}
}
