package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	providerv1 "github.com/just-Luka/payments-stack/gen/provider/v1"
	"github.com/just-Luka/payments-stack/pspgw/gwtest"
	"github.com/just-Luka/payments-stack/pspgw/internal/server"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

const (
	alphaSecret = "alpha-test-secret-0123456789"
	bravoSecret = "bravo-test-secret-0123456789"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// stack is a simulator and a gateway that know each other.
type stack struct {
	t       *testing.T
	sim     *sim.Server
	gateway *gwtest.Gateway
	client  providerv1.GatewayServiceClient
	conn    *grpc.ClientConn
	logs    *lockedBuffer
	stopped bool
}

// startStack runs a simulator and a gateway and tells each where the
// other is.
func startStack(t *testing.T, simCfg sim.Config, gwCfg gwtest.Config) *stack {
	t.Helper()
	simCfg.AlphaSecret, simCfg.BravoSecret = alphaSecret, bravoSecret
	if simCfg.StepDelay == 0 {
		simCfg.StepDelay = 5 * time.Millisecond
	}
	if simCfg.WebhookTimeout == 0 {
		// Well above the gateway's wait for the broker, so that a slow
		// machine does not turn a 503 into a try without an answer.
		simCfg.WebhookTimeout = 10 * time.Second
	}
	s := &stack{t: t, logs: &lockedBuffer{}}
	var err error
	if s.sim, err = sim.Start(simCfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.sim.Close)

	gwCfg.AlphaURL, gwCfg.BravoURL = s.sim.AlphaURL(), s.sim.BravoURL()
	gwCfg.AlphaWebhookSecret, gwCfg.BravoWebhookSecret = alphaSecret, bravoSecret
	gwCfg.Logger = slog.New(slog.NewJSONHandler(s.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if s.gateway, err = gwtest.Start(gwCfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.stop() })
	s.sim.SetWebhookURL(s.gateway.WebhookURL)

	s.conn, err = grpc.NewClient(s.gateway.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.conn.Close() })
	s.client = providerv1.NewGatewayServiceClient(s.conn)
	return s
}

// stop shuts the gateway down once and returns what Run returned.
func (s *stack) stop() error {
	if s.stopped {
		return nil
	}
	s.stopped = true
	return s.gateway.Stop()
}

func (s *stack) ctx() context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+s.gateway.Token)
}

func attemptID(n int) string { return fmt.Sprintf("5b0f6f0e-3d0a-4a53-9a51-%012d", n) }
func paymentID(n int) string { return fmt.Sprintf("0e1b7c1c-6a3e-4b56-8f4e-%012d", n) }

func (s *stack) initiate(providerName string, n int, tokenPrefix string) (*providerv1.InitiateResponse, error) {
	return s.client.Initiate(s.ctx(), &providerv1.InitiateRequest{
		AttemptId:       attemptID(n),
		PaymentId:       paymentID(n),
		Provider:        providerName,
		Direction:       providerv1.Direction_DIRECTION_DEPOSIT,
		AmountMinor:     25000,
		Currency:        "EUR",
		Method:          providerv1.Method_METHOD_CARD,
		InstrumentToken: tokenPrefix + "4f18a7c2",
	})
}

func (s *stack) get(path string) (int, string) {
	s.t.Helper()
	resp, err := http.Get(s.gateway.HTTPURL + path)
	if err != nil {
		s.t.Fatalf("GET %s: %v", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func (s *stack) idle() {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := s.sim.WaitIdle(ctx); err != nil {
		s.t.Fatalf("the simulator did not become idle: %v", err)
	}
}

// noKafka is an address that refuses connections.
var noKafka = []string{"127.0.0.1:1"}

// The whole gateway without a broker: the gRPC side works, readiness says
// no, and a webhook is answered with 503 so that the provider keeps it.
func TestGatewayWithoutKafka(t *testing.T) {
	s := startStack(t, sim.Config{WebhookAttempts: 2, WebhookBackoff: time.Millisecond}, gwtest.Config{KafkaBrokers: noKafka})

	if code, _ := s.get("/healthz"); code != http.StatusOK {
		t.Errorf("healthz answered %d", code)
	}
	if code, body := s.get("/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, `"failed":["kafka"]`) {
		t.Errorf("readyz answered %d %s, want 503 naming kafka", code, body)
	}

	// Health needs no token; everything else does.
	health := healthpb.NewHealthClient(s.conn)
	if resp, err := health.Check(context.Background(), &healthpb.HealthCheckRequest{Service: "provider.v1.GatewayService"}); err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("Health/Check = %v, %v", resp.GetStatus(), err)
	}
	if _, err := s.client.GetStatus(context.Background(), &providerv1.GetStatusRequest{AttemptId: attemptID(1), Provider: "alpha"}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("GetStatus without a token: code = %v", status.Code(err))
	}

	// A payment that stays pending: no webhook is involved.
	resp, err := s.initiate("alpha", 1, sim.TokenStuck)
	if err != nil || resp.GetResult() != providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED || resp.GetProviderRef() == "" {
		t.Fatalf("Initiate = %v, %v", resp, err)
	}
	st, err := s.client.GetStatus(s.ctx(), &providerv1.GetStatusRequest{AttemptId: attemptID(1), Provider: "alpha"})
	if err != nil || st.GetStatus() != providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING || st.GetProviderRef() != resp.GetProviderRef() {
		t.Errorf("GetStatus = %v, %v", st, err)
	}

	// A payment with a webhook: the gateway cannot publish it.
	if _, err := s.initiate("bravo", 2, sim.TokenOK); err != nil {
		t.Fatal(err)
	}
	s.idle()
	deliveries := s.sim.Deliveries()
	if len(deliveries) != 2 {
		t.Fatalf("the simulator tried %d times, want 2", len(deliveries))
	}
	for _, d := range deliveries {
		if d.HTTPStatus != http.StatusServiceUnavailable {
			t.Errorf("try %d was answered %d, want 503", d.Try, d.HTTPStatus)
		}
	}

	code, text := s.get("/metrics")
	if code != http.StatusOK {
		t.Fatalf("metrics answered %d", code)
	}
	for _, line := range []string{
		`pspgw_webhooks_total{provider="bravo",result="publish_failed"} 2`,
		`pspgw_webhooks_total{provider="bravo",result="published"} 0`,
		`pspgw_provider_requests_total{call="initiate",outcome="accepted",provider="alpha"} 1`,
		`pspgw_provider_requests_total{call="initiate",outcome="accepted",provider="bravo"} 1`,
		`pspgw_provider_requests_total{call="status",outcome="pending",provider="alpha"} 1`,
		`pspgw_provider_request_duration_seconds_count{call="initiate",provider="alpha"} 1`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("/metrics does not contain %q", line)
		}
	}

	if err := s.stop(); err != nil {
		t.Errorf("Run() = %v", err)
	}
	// Every log line is JSON, and none holds a secret or a token.
	logs := s.logs.String()
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Errorf("log line is not JSON: %s", line)
		}
	}
	for _, secret := range []string{alphaSecret, bravoSecret, s.gateway.Token, "4f18a7c2"} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log contains %q", secret)
		}
	}
	for _, want := range []string{"pspgw started", "pspgw stopped", "webhook not published"} {
		if !strings.Contains(logs, want) {
			t.Errorf("the log has no line %q", want)
		}
	}
}

// One attempt id sent twice, and many times at once, starts one payment.
func TestInitiateTwiceStartsOnePayment(t *testing.T) {
	s := startStack(t, sim.Config{}, gwtest.Config{KafkaBrokers: noKafka})
	for i, name := range []string{"alpha", "bravo"} {
		first, err := s.initiate(name, i+1, sim.TokenStuck)
		if err != nil {
			t.Fatal(err)
		}
		const copies = 8
		refs := make([]string, copies)
		var wg sync.WaitGroup
		for c := range copies {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := s.initiate(name, i+1, sim.TokenStuck)
				if err != nil {
					t.Errorf("%s: %v", name, err)
					return
				}
				refs[c] = resp.GetProviderRef()
			}()
		}
		wg.Wait()
		for _, ref := range refs {
			if ref != first.GetProviderRef() {
				t.Errorf("%s: one attempt got the references %q and %q", name, first.GetProviderRef(), ref)
			}
		}
		if held, ok := s.sim.Lookup(name, attemptID(i+1)); !ok || held.Ref != first.GetProviderRef() {
			t.Errorf("%s: the provider holds %+v", name, held)
		}
	}
}

// A stop signal during a provider call: the call ends with its own answer
// or its own time limit, and the gateway stops cleanly after it.
func TestShutdownWaitsForAProviderCall(t *testing.T) {
	s := startStack(t, sim.Config{HangDuration: 30 * time.Second}, gwtest.Config{KafkaBrokers: noKafka, ProviderTimeout: 500 * time.Millisecond})

	result := make(chan error, 1)
	go func() {
		_, err := s.initiate("alpha", 1, sim.TokenHang)
		result <- err
	}()
	// Let the call reach the provider, then stop the gateway.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := s.sim.Lookup(sim.Alpha, attemptID(1)); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the call did not reach the provider")
		}
		time.Sleep(5 * time.Millisecond)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- s.stop() }()

	select {
	case err := <-result:
		// Not UNAVAILABLE: the provider has the payment.
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("the call in flight ended with %v, want DeadlineExceeded", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the call in flight never ended")
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Errorf("Run() = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the gateway did not stop")
	}
	// The ports are closed.
	if conn, err := net.DialTimeout("tcp", s.gateway.GRPCAddr, time.Second); err == nil {
		_ = conn.Close()
		t.Error("the gRPC port is still open after the stop")
	}
}

func TestRunRefusesABadConfiguration(t *testing.T) {
	valid := server.Config{
		HTTPAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0",
		APITokens: []string{gwtest.Token},
		AlphaURL:  "http://127.0.0.1:1/alpha", BravoURL: "http://127.0.0.1:1/bravo",
		AlphaWebhookSecret: alphaSecret, BravoWebhookSecret: bravoSecret,
		KafkaBrokers: noKafka, KafkaTopic: "psp.events.v1",
		ProviderTimeout: time.Second, PublishTimeout: time.Second, ShutdownTimeout: time.Second,
	}
	tests := map[string]func(c *server.Config){
		"no tokens":               func(c *server.Config) { c.APITokens = nil },
		"a short token":           func(c *server.Config) { c.APITokens = []string{"short"} },
		"a short alpha secret":    func(c *server.Config) { c.AlphaWebhookSecret = "short" },
		"no bravo secret":         func(c *server.Config) { c.BravoWebhookSecret = "" },
		"alpha URL is not a URL":  func(c *server.Config) { c.AlphaURL = "alpha" },
		"no brokers":              func(c *server.Config) { c.KafkaBrokers = nil },
		"publish timeout too low": func(c *server.Config) { c.PublishTimeout = time.Millisecond },
		"no provider timeout":     func(c *server.Config) { c.ProviderTimeout = 0 },
		"HTTP address not usable": func(c *server.Config) { c.HTTPAddr = "256.0.0.1:99999" },
		"gRPC address not usable": func(c *server.Config) { c.GRPCAddr = "256.0.0.1:99999" },
	}
	for name, breakIt := range tests {
		cfg := valid
		breakIt(&cfg)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := server.Run(ctx, cfg, slog.New(slog.DiscardHandler), server.Options{})
		cancel()
		if err == nil {
			t.Errorf("%s: Run() = nil, want an error", name)
		}
		if err != nil && (strings.Contains(err.Error(), alphaSecret) || strings.Contains(err.Error(), gwtest.Token)) {
			t.Errorf("%s: the error repeats a secret: %v", name, err)
		}
	}
}
