//go:build integration

// These tests put the client in front of the real gateway, which talks to
// the provider simulator. Nothing in between is faked, so what the saga
// relies on is checked where it comes from: which failures the gateway
// reports as UNAVAILABLE, and how they arrive at this client. They need
// Docker, for the Kafka broker the gateway wants:
//
//	go test -tags=integration ./payd/internal/adapters/gatewayclient/ -count=1
package gatewayclient_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/internal/testkit"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/gatewayclient"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/pspgw/gwtest"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

const (
	alphaSecret = "alpha-secret-0123456789"
	bravoSecret = "bravo-secret-0123456789"
	// The gateway gives a provider this long; the simulator's hang is longer.
	providerTimeout = 300 * time.Millisecond
	hangDuration    = time.Second
)

// Set by TestMain.
var kafka *testkit.Kafka

func TestMain(m *testing.M) {
	os.Exit(runWithKafka(m))
}

// runWithKafka starts one broker for all tests and removes it afterwards,
// also when the start fails half-way.
func runWithKafka(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var err error
	kafka, err = testkit.StartKafka(ctx)
	defer func() {
		if err := kafka.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "remove kafka:", err)
		}
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, "start kafka:", err)
		return 1
	}
	return m.Run()
}

type stack struct {
	sim     *sim.Server
	gateway *gwtest.Gateway
	client  *gatewayclient.Client
	seq     int
}

// start runs a simulator, a gateway in front of it, and a client.
func start(t *testing.T) *stack {
	t.Helper()
	topic := "psp.events.v1." + strings.ToLower(strings.NewReplacer("/", ".", "_", ".").Replace(t.Name()))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafka.CreateTopics(ctx, 1, topic); err != nil {
		t.Fatal(err)
	}
	simulator, err := sim.Start(sim.Config{AlphaSecret: alphaSecret, BravoSecret: bravoSecret, HangDuration: hangDuration})
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := gwtest.Start(gwtest.Config{
		AlphaURL: simulator.AlphaURL(), BravoURL: simulator.BravoURL(),
		AlphaWebhookSecret: alphaSecret, BravoWebhookSecret: bravoSecret,
		KafkaBrokers: kafka.Brokers, KafkaTopic: topic, ProviderTimeout: providerTimeout,
	})
	if err != nil {
		simulator.Close()
		t.Fatal(err)
	}
	simulator.SetWebhookURL(gateway.WebhookURL)
	client, err := gatewayclient.New(gatewayclient.Config{Addr: gateway.GRPCAddr, Token: gateway.Token})
	if err != nil {
		t.Fatal(err)
	}
	s := &stack{sim: simulator, gateway: gateway, client: client}
	t.Cleanup(func() {
		_ = client.Close()
		if s.gateway != nil {
			_ = s.gateway.Stop()
		}
		simulator.Close()
	})
	return s
}

// request makes an Initiate request with fresh ids.
func (s *stack) request(provider, tokenPrefix string) app.InitiateRequest {
	s.seq++
	return app.InitiateRequest{
		AttemptID:       fmt.Sprintf("a0000000-0000-4000-8000-%012d", s.seq),
		PaymentID:       fmt.Sprintf("b0000000-0000-4000-8000-%012d", s.seq),
		Provider:        provider,
		Direction:       domain.Deposit,
		AmountMinor:     2500,
		Currency:        "EUR",
		Method:          domain.Card,
		InstrumentToken: domain.InstrumentToken(tokenPrefix + "4242"),
	}
}

func ctxOf(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// statusBecomes asks until the provider reports want.
func (s *stack) statusBecomes(t *testing.T, r app.InitiateRequest, want domain.ProviderStatus) app.StatusAnswer {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		answer, err := s.client.GetStatus(ctxOf(t, 5*time.Second), app.StatusRequest{AttemptID: r.AttemptID, Provider: r.Provider})
		if err == nil && answer.Status == want {
			return answer
		}
		if time.Now().After(deadline) {
			t.Fatalf("status of %s at %s: %+v, %v; want %v", r.AttemptID, r.Provider, answer, err, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAnAcceptedPaymentAtEachProvider(t *testing.T) {
	s := start(t)
	if err := s.client.Ready(ctxOf(t, 5*time.Second)); err != nil {
		t.Fatalf("the gateway is not ready: %v", err)
	}
	for _, provider := range []string{sim.Alpha, sim.Bravo} {
		for _, direction := range []domain.Direction{domain.Deposit, domain.Withdrawal} {
			r := s.request(provider, sim.TokenOK)
			r.Direction = direction
			answer, err := s.client.Initiate(ctxOf(t, 5*time.Second), r)
			if err != nil || !answer.Accepted || answer.ProviderRef == "" || answer.DeclineCode != "" {
				t.Fatalf("%s %s: %+v, %v", provider, direction, answer, err)
			}
			// The provider got what was sent, under the attempt id.
			held, ok := s.sim.Lookup(provider, r.AttemptID)
			if !ok {
				t.Fatalf("%s has no payment under the attempt id", provider)
			}
			if held.PaymentID != r.PaymentID || held.AmountMinor != 2500 || held.Currency != "EUR" ||
				held.Token != r.InstrumentToken.Reveal() || held.Ref != answer.ProviderRef {
				t.Errorf("%s holds %+v", provider, held)
			}
			status := s.statusBecomes(t, r, domain.StatusSucceeded)
			if status.ProviderRef != answer.ProviderRef {
				t.Errorf("status names %q, initiate named %q", status.ProviderRef, answer.ProviderRef)
			}

			// A repeat with the same attempt id is the same payment.
			again, err := s.client.Initiate(ctxOf(t, 5*time.Second), r)
			if err != nil || !again.Accepted || again.ProviderRef != answer.ProviderRef {
				t.Errorf("%s: the repeat answered %+v, %v", provider, again, err)
			}
		}
	}
}

func TestDeclines(t *testing.T) {
	s := start(t)
	cases := []struct {
		provider, token string
		code            string
		retryable       bool
	}{
		{sim.Alpha, sim.TokenDecline, "insufficient_funds", false},
		{sim.Bravo, sim.TokenDecline, "insufficient_funds", false},
		{sim.Alpha, sim.TokenUnsupported, "unsupported_instrument", true},
		{sim.Alpha, "tok_nothing_known_", "invalid_instrument", false},
	}
	for _, c := range cases {
		answer, err := s.client.Initiate(ctxOf(t, 5*time.Second), s.request(c.provider, c.token))
		if err != nil {
			t.Fatalf("%s %s: %v", c.provider, c.token, err)
		}
		if answer.Accepted || answer.DeclineCode != c.code || answer.RetryableElsewhere != c.retryable {
			t.Errorf("%s %s: %+v, want %s retryable=%v", c.provider, c.token, answer, c.code, c.retryable)
		}
	}
	// What alpha does not support, bravo takes.
	answer, err := s.client.Initiate(ctxOf(t, 5*time.Second), s.request(sim.Bravo, sim.TokenUnsupported))
	if err != nil || !answer.Accepted {
		t.Errorf("bravo: %+v, %v", answer, err)
	}
}

// The provider answers 503 and takes nothing. The gateway says UNAVAILABLE,
// and this client must hear exactly that: it is what lets the saga retry
// and fall back.
func TestAProviderThatIsDownTookNothing(t *testing.T) {
	s := start(t)
	r := s.request(sim.Alpha, sim.TokenDown)
	_, err := s.client.Initiate(ctxOf(t, 5*time.Second), r)
	if !errors.Is(err, app.ErrProviderUnavailable) {
		t.Fatalf("want provider unavailable, got %v", err)
	}
	if _, ok := s.sim.Lookup(sim.Alpha, r.AttemptID); ok {
		t.Error("the provider holds a payment it answered 503 for")
	}
	// It never existed there, and the status says so.
	s.statusBecomes(t, r, domain.StatusNotFound)

	// Bravo is up for the same token.
	answer, err := s.client.Initiate(ctxOf(t, 5*time.Second), s.request(sim.Bravo, sim.TokenDown))
	if err != nil || !answer.Accepted {
		t.Errorf("bravo: %+v, %v", answer, err)
	}
}

// The provider takes the request and does not answer in time. The gateway
// says DEADLINE_EXCEEDED. This must never read as "took nothing": the
// payment exists at the provider, and only the status shows it.
func TestAProviderThatHangsLeavesTheOutcomeUnknown(t *testing.T) {
	s := start(t)
	r := s.request(sim.Alpha, sim.TokenHang)
	begun := time.Now()
	_, err := s.client.Initiate(ctxOf(t, 5*time.Second), r)
	if err == nil || errors.Is(err, app.ErrProviderUnavailable) || !errors.Is(err, gatewayclient.ErrOutcomeUnknown) {
		t.Fatalf("want outcome unknown, got %v", err)
	}
	if took := time.Since(begun); took > hangDuration {
		t.Errorf("the gateway's time limit is %s; the call took %s", providerTimeout, took)
	}
	if _, ok := s.sim.Lookup(sim.Alpha, r.AttemptID); !ok {
		t.Fatal("the premise is wrong: the provider does not hold the payment")
	}
	s.statusBecomes(t, r, domain.StatusSucceeded)
}

// The client's own deadline, shorter than the gateway's: the same reading.
func TestTheCallersDeadlineLeavesTheOutcomeUnknown(t *testing.T) {
	s := start(t)
	r := s.request(sim.Bravo, sim.TokenHang)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := s.client.Initiate(ctx, r)
	if err == nil || errors.Is(err, app.ErrProviderUnavailable) || !errors.Is(err, gatewayclient.ErrOutcomeUnknown) {
		t.Fatalf("want outcome unknown, got %v", err)
	}
	s.statusBecomes(t, r, domain.StatusSucceeded)
}

func TestStatusOfEveryKind(t *testing.T) {
	s := start(t)
	never := s.request(sim.Alpha, sim.TokenOK)
	answer, err := s.client.GetStatus(ctxOf(t, 5*time.Second), app.StatusRequest{AttemptID: never.AttemptID, Provider: sim.Alpha})
	if err != nil || answer.Status != domain.StatusNotFound {
		t.Errorf("an attempt the provider never saw: %+v, %v", answer, err)
	}

	for _, provider := range []string{sim.Alpha, sim.Bravo} {
		stuck := s.request(provider, sim.TokenStuck)
		if a, err := s.client.Initiate(ctxOf(t, 5*time.Second), stuck); err != nil || !a.Accepted {
			t.Fatalf("%s stuck: %+v, %v", provider, a, err)
		}
		s.statusBecomes(t, stuck, domain.StatusPending)

		silent := s.request(provider, sim.TokenSilent)
		if a, err := s.client.Initiate(ctxOf(t, 5*time.Second), silent); err != nil || !a.Accepted {
			t.Fatalf("%s silent: %+v, %v", provider, a, err)
		}
		s.statusBecomes(t, silent, domain.StatusSucceeded)

		late := s.request(provider, sim.TokenLateFail)
		if a, err := s.client.Initiate(ctxOf(t, 5*time.Second), late); err != nil || !a.Accepted {
			t.Fatalf("%s late fail: %+v, %v", provider, a, err)
		}
		failed := s.statusBecomes(t, late, domain.StatusFailed)
		if failed.FailureCode == "" {
			t.Errorf("%s: a failed status without a code", provider)
		}
	}
}

// Failures the gateway reports with other codes. None of them may read as
// "the provider took nothing".
func TestOtherFailuresOfTheGatewayAreNotUnavailable(t *testing.T) {
	s := start(t)

	unknownProvider := s.request("charlie", sim.TokenOK)
	if _, err := s.client.Initiate(ctxOf(t, 5*time.Second), unknownProvider); err == nil || errors.Is(err, app.ErrProviderUnavailable) {
		t.Errorf("a provider the gateway does not know: %v", err)
	}

	badAmount := s.request(sim.Alpha, sim.TokenOK)
	badAmount.AmountMinor = 0
	if _, err := s.client.Initiate(ctxOf(t, 5*time.Second), badAmount); err == nil || errors.Is(err, app.ErrProviderUnavailable) {
		t.Errorf("an amount of zero: %v", err)
	}

	wrongToken, err := gatewayclient.New(gatewayclient.Config{Addr: s.gateway.GRPCAddr, Token: "not-the-gateways-token"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wrongToken.Close() }()
	_, err = wrongToken.Initiate(ctxOf(t, 5*time.Second), s.request(sim.Alpha, sim.TokenOK))
	if err == nil || errors.Is(err, app.ErrProviderUnavailable) {
		t.Errorf("a wrong token: %v", err)
	}
	if err != nil && strings.Contains(err.Error(), "not-the-gateways-token") {
		t.Errorf("the error repeats the token: %v", err)
	}
	// The health check is open, as the contract says.
	if err := wrongToken.Ready(ctxOf(t, 5*time.Second)); err != nil {
		t.Errorf("Ready with a wrong token: %v", err)
	}
}

// The provider itself is gone: the gateway cannot connect, and says
// UNAVAILABLE.
func TestAProviderThatCannotBeReachedTookNothing(t *testing.T) {
	s := start(t)
	s.sim.Close()
	_, err := s.client.Initiate(ctxOf(t, 5*time.Second), s.request(sim.Alpha, sim.TokenOK))
	if !errors.Is(err, app.ErrProviderUnavailable) {
		t.Fatalf("want provider unavailable, got %v", err)
	}
	// The gateway itself is fine.
	if err := s.client.Ready(ctxOf(t, 5*time.Second)); err != nil {
		t.Errorf("Ready: %v", err)
	}
}

// The gateway is gone: nothing can be sent, the client is not ready, and
// the saga may retry.
func TestAGatewayThatIsGone(t *testing.T) {
	s := start(t)
	if a, err := s.client.Initiate(ctxOf(t, 5*time.Second), s.request(sim.Alpha, sim.TokenOK)); err != nil || !a.Accepted {
		t.Fatalf("before: %+v, %v", a, err)
	}
	if err := s.gateway.Stop(); err != nil {
		t.Fatalf("stop the gateway: %v", err)
	}
	s.gateway = nil

	if err := s.client.Ready(ctxOf(t, 5*time.Second)); err == nil {
		t.Error("Ready without a gateway")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := s.client.Initiate(ctxOf(t, 5*time.Second), s.request(sim.Alpha, sim.TokenOK))
		if errors.Is(err, app.ErrProviderUnavailable) {
			break
		}
		if err == nil || time.Now().After(deadline) {
			t.Fatalf("a call without a gateway: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := len(s.sim.Deliveries()); got > 1 {
		t.Errorf("%d webhook tries for one payment", got)
	}
}
