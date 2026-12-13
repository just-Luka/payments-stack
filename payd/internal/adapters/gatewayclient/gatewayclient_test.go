package gatewayclient

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	providerv1 "github.com/just-Luka/payments-stack/gen/provider/v1"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

const testToken = "gateway-token-0123456789"

// fakeGateway is a gateway whose answers the test chooses.
type fakeGateway struct {
	providerv1.UnimplementedGatewayServiceServer

	mu       sync.Mutex
	initiate func(ctx context.Context, r *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error)
	status   func(ctx context.Context, r *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error)
	seen     []metadata.MD
}

func (f *fakeGateway) note(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	f.seen = append(f.seen, md)
	f.mu.Unlock()
}

func (f *fakeGateway) Initiate(ctx context.Context, r *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
	f.note(ctx)
	f.mu.Lock()
	h := f.initiate
	f.mu.Unlock()
	return h(ctx, r)
}

func (f *fakeGateway) GetStatus(ctx context.Context, r *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
	f.note(ctx)
	f.mu.Lock()
	h := f.status
	f.mu.Unlock()
	return h(ctx, r)
}

// recordingListener remembers the server's side of every connection, so a
// test can cut them.
type recordingListener struct {
	net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func (l *recordingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.mu.Lock()
		l.conns = append(l.conns, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *recordingListener) cut() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		_ = c.Close()
	}
	l.conns = nil
}

type harness struct {
	client   *Client
	fake     *fakeGateway
	health   *health.Server
	listener *recordingListener
	server   *grpc.Server
}

// start runs a gRPC server in memory and a client connected to it.
func start(t *testing.T) *harness {
	t.Helper()
	buf := bufconn.Listen(1 << 20)
	h := &harness{fake: &fakeGateway{}, health: health.NewServer(), listener: &recordingListener{Listener: buf}, server: grpc.NewServer()}
	providerv1.RegisterGatewayServiceServer(h.server, h.fake)
	healthpb.RegisterHealthServer(h.server, h.health)
	h.health.SetServingStatus(providerv1.GatewayService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = h.server.Serve(h.listener)
	}()

	client, err := New(Config{
		Addr:  "passthrough:///bufnet",
		Token: testToken,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return buf.DialContext(ctx)
		})},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.client = client
	t.Cleanup(func() {
		_ = client.Close()
		h.server.Stop()
		<-served
	})
	return h
}

func initiateRequest() app.InitiateRequest {
	return app.InitiateRequest{
		AttemptID:       "a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03",
		PaymentID:       "d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33",
		Provider:        "alpha",
		Direction:       domain.Deposit,
		AmountMinor:     5000,
		Currency:        "EUR",
		Method:          domain.Card,
		InstrumentToken: "tok_ok_4242424242",
	}
}

func statusRequest() app.StatusRequest {
	return app.StatusRequest{AttemptID: "a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03", Provider: "alpha"}
}

func ctxShort(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

var allFailureCodes = []codes.Code{
	codes.Canceled, codes.Unknown, codes.InvalidArgument, codes.DeadlineExceeded, codes.NotFound,
	codes.AlreadyExists, codes.PermissionDenied, codes.ResourceExhausted, codes.FailedPrecondition,
	codes.Aborted, codes.OutOfRange, codes.Unimplemented, codes.Internal, codes.Unavailable,
	codes.DataLoss, codes.Unauthenticated,
}

// Only UNAVAILABLE from the gateway says that the provider took nothing.
// Every other code leaves the outcome open.
func TestOnlyUnavailableFromTheGatewayMeansTheProviderTookNothing(t *testing.T) {
	h := start(t)
	for _, code := range allFailureCodes {
		t.Run(code.String(), func(t *testing.T) {
			h.fake.mu.Lock()
			h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
				return nil, status.Error(code, "the gateway says so")
			}
			h.fake.status = func(context.Context, *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
				return nil, status.Error(code, "the gateway says so")
			}
			h.fake.mu.Unlock()

			_, initiateErr := h.client.Initiate(ctxShort(t), initiateRequest())
			_, statusErr := h.client.GetStatus(ctxShort(t), statusRequest())
			for call, err := range map[string]error{"Initiate": initiateErr, "GetStatus": statusErr} {
				if err == nil {
					t.Fatalf("%s: no error for %s", call, code)
				}
				unavailable := errors.Is(err, app.ErrProviderUnavailable)
				unknown := errors.Is(err, ErrOutcomeUnknown)
				if want := code == codes.Unavailable; unavailable != want || unknown == want {
					t.Errorf("%s with %s: provider unavailable = %v, outcome unknown = %v (%v)", call, code, unavailable, unknown, err)
				}
			}
		})
	}
}

// The gateway may already have written response headers when it answers
// UNAVAILABLE. It is still the gateway's own word.
func TestUnavailableAfterResponseHeadersIsStillTheGatewaysWord(t *testing.T) {
	h := start(t)
	h.fake.initiate = func(ctx context.Context, _ *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		if err := grpc.SendHeader(ctx, metadata.Pairs("x-early", "1")); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "the provider did not take the request")
	}
	_, err := h.client.Initiate(ctxShort(t), initiateRequest())
	if !errors.Is(err, app.ErrProviderUnavailable) {
		t.Fatalf("want provider unavailable, got %v", err)
	}
}

// The money case. The request reached the gateway, and then the
// connection broke before any answer. The gRPC library reports that as
// UNAVAILABLE too, but the gateway may have passed the request on, so the
// saga must not hear "the provider took nothing".
func TestAConnectionThatBreaksAfterTheRequestWasSentIsUnknown(t *testing.T) {
	for _, call := range []string{"Initiate", "GetStatus"} {
		t.Run(call, func(t *testing.T) {
			h := start(t)
			arrived := make(chan struct{})
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
				close(arrived)
				<-release
				return &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED}, nil
			}
			h.fake.status = func(context.Context, *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
				close(arrived)
				<-release
				return &providerv1.GetStatusResponse{Status: providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING}, nil
			}
			go func() {
				<-arrived
				h.listener.cut()
			}()

			var err error
			if call == "Initiate" {
				_, err = h.client.Initiate(ctxShort(t), initiateRequest())
			} else {
				_, err = h.client.GetStatus(ctxShort(t), statusRequest())
			}
			if err == nil {
				t.Fatal("the call succeeded over a cut connection")
			}
			// The premise of the test: the library does use UNAVAILABLE here.
			if !strings.Contains(err.Error(), codes.Unavailable.String()) {
				t.Fatalf("the library reported the cut as something else than UNAVAILABLE: %v", err)
			}
			if errors.Is(err, app.ErrProviderUnavailable) {
				t.Fatalf("a request that was sent was reported as not taken: %v", err)
			}
			if !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("want outcome unknown, got %v", err)
			}
		})
	}
}

// The same when the whole server dies during the call.
func TestAServerThatDiesDuringTheCallIsUnknown(t *testing.T) {
	h := start(t)
	arrived := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		close(arrived)
		<-release
		return nil, status.Error(codes.Internal, "never sent")
	}
	go func() {
		<-arrived
		h.server.Stop()
	}()
	_, err := h.client.Initiate(ctxShort(t), initiateRequest())
	if err == nil || errors.Is(err, app.ErrProviderUnavailable) || !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("want outcome unknown, got %v", err)
	}
}

// Without a connection nothing was sent: retrying and falling back are safe.
func TestACallThatWasNeverSentMeansTheProviderTookNothing(t *testing.T) {
	client, err := New(Config{
		Addr:  "passthrough:///nowhere",
		Token: testToken,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return nil, errors.New("connection refused")
		})},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	_, err = client.Initiate(ctxShort(t), initiateRequest())
	if !errors.Is(err, app.ErrProviderUnavailable) {
		t.Fatalf("Initiate: want provider unavailable, got %v", err)
	}
	_, err = client.GetStatus(ctxShort(t), statusRequest())
	if !errors.Is(err, app.ErrProviderUnavailable) {
		t.Fatalf("GetStatus: want provider unavailable, got %v", err)
	}
	if err := client.Ready(ctxShort(t)); err == nil {
		t.Fatal("Ready: a gateway that cannot be reached is not ready")
	}
}

// After the gateway is gone, the next call finds no connection.
func TestACallAfterTheServerIsGoneWasNeverSent(t *testing.T) {
	h := start(t)
	h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		return &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED}, nil
	}
	if _, err := h.client.Initiate(ctxShort(t), initiateRequest()); err != nil {
		t.Fatalf("first call: %v", err)
	}
	h.server.Stop()
	_ = h.listener.Close()

	// The library notices the loss a moment later; until then a call can
	// still be handed to the dying connection, and that is "unknown".
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := h.client.Initiate(ctxShort(t), initiateRequest())
		if err == nil {
			t.Fatal("a call succeeded without a server")
		}
		if errors.Is(err, app.ErrProviderUnavailable) {
			return
		}
		if !errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("neither of the two kinds: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("still not reported as never sent: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestADeadlineThatPassesDuringTheCallIsUnknown(t *testing.T) {
	h := start(t)
	h.fake.initiate = func(ctx context.Context, _ *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := h.client.Initiate(ctx, initiateRequest())
	if err == nil || errors.Is(err, app.ErrProviderUnavailable) || !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("want outcome unknown, got %v", err)
	}
	if !strings.Contains(err.Error(), codes.DeadlineExceeded.String()) {
		t.Fatalf("want DeadlineExceeded in %v", err)
	}
}

func TestACancelledCallIsUnknown(t *testing.T) {
	h := start(t)
	arrived := make(chan struct{})
	h.fake.initiate = func(ctx context.Context, _ *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		close(arrived)
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-arrived
		cancel()
	}()
	_, err := h.client.Initiate(ctx, initiateRequest())
	if err == nil || errors.Is(err, app.ErrProviderUnavailable) || !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("want outcome unknown, got %v", err)
	}
}

// The call carries the caller's deadline to the gateway, and a default
// when the caller has none.
func TestTheDeadlineTravelsWithTheCall(t *testing.T) {
	h := start(t)
	var left time.Duration
	h.fake.status = func(ctx context.Context, _ *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
		d, ok := ctx.Deadline()
		if !ok {
			return nil, status.Error(codes.Internal, "no deadline")
		}
		left = time.Until(d)
		return &providerv1.GetStatusResponse{Status: providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := h.client.GetStatus(ctx, statusRequest()); err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if left <= 0 || left > 3*time.Second {
		t.Fatalf("the gateway saw %s left of a 3s deadline", left)
	}

	if _, err := h.client.GetStatus(context.Background(), statusRequest()); err != nil {
		t.Fatalf("GetStatus without deadline: %v", err)
	}
	if left <= 3*time.Second || left > DefaultTimeout {
		t.Fatalf("the gateway saw %s left; want the default of %s", left, DefaultTimeout)
	}
}

func TestEveryCallCarriesTheBearerTokenOnce(t *testing.T) {
	h := start(t)
	h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		return &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED}, nil
	}
	h.fake.status = func(context.Context, *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
		return &providerv1.GetStatusResponse{Status: providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING}, nil
	}
	// A caller's own value must not travel next to the token.
	ctx := metadata.AppendToOutgoingContext(ctxShort(t), "authorization", "Bearer something-else", "x-kept", "yes")
	if _, err := h.client.Initiate(ctx, initiateRequest()); err != nil {
		t.Fatalf("Initiate: %v", err)
	}
	if _, err := h.client.GetStatus(ctxShort(t), statusRequest()); err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	if len(h.fake.seen) != 2 {
		t.Fatalf("the gateway saw %d calls, want 2", len(h.fake.seen))
	}
	for i, md := range h.fake.seen {
		got := md.Get("authorization")
		if len(got) != 1 || got[0] != "Bearer "+testToken {
			t.Errorf("call %d: authorization has %d values", i, len(got))
		}
	}
	if got := h.fake.seen[0].Get("x-kept"); len(got) != 1 {
		t.Errorf("the caller's other metadata was lost")
	}
}

func TestInitiateSendsTheRequestAsItIs(t *testing.T) {
	h := start(t)
	var got *providerv1.InitiateRequest
	h.fake.initiate = func(_ context.Context, r *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		got = r
		return &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED, ProviderRef: "ch_1"}, nil
	}
	cases := []struct {
		direction domain.Direction
		method    domain.Method
		wantDir   providerv1.Direction
		wantMeth  providerv1.Method
	}{
		{domain.Deposit, domain.Card, providerv1.Direction_DIRECTION_DEPOSIT, providerv1.Method_METHOD_CARD},
		{domain.Withdrawal, domain.BankTransfer, providerv1.Direction_DIRECTION_WITHDRAWAL, providerv1.Method_METHOD_BANK_TRANSFER},
		{domain.Deposit, domain.EWallet, providerv1.Direction_DIRECTION_DEPOSIT, providerv1.Method_METHOD_EWALLET},
	}
	for _, c := range cases {
		req := initiateRequest()
		req.Direction, req.Method = c.direction, c.method
		answer, err := h.client.Initiate(ctxShort(t), req)
		if err != nil {
			t.Fatalf("Initiate: %v", err)
		}
		if !answer.Accepted || answer.ProviderRef != "ch_1" {
			t.Errorf("answer = %+v", answer)
		}
		if got.GetAttemptId() != req.AttemptID || got.GetPaymentId() != req.PaymentID || got.GetProvider() != "alpha" ||
			got.GetAmountMinor() != 5000 || got.GetCurrency() != "EUR" || got.GetInstrumentToken() != "tok_ok_4242424242" ||
			got.GetDirection() != c.wantDir || got.GetMethod() != c.wantMeth {
			t.Errorf("the gateway got %v", got)
		}
	}
}

// A request this client cannot express is refused before anything is sent,
// and not as "the provider is unavailable": a retry would fail the same way.
func TestInitiateRefusesWhatItCannotExpress(t *testing.T) {
	h := start(t)
	called := false
	h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		called = true
		return nil, status.Error(codes.Internal, "must not be called")
	}
	for _, change := range []func(*app.InitiateRequest){
		func(r *app.InitiateRequest) { r.Direction = "REFUND" },
		func(r *app.InitiateRequest) { r.Method = "CASH" },
	} {
		req := initiateRequest()
		change(&req)
		_, err := h.client.Initiate(ctxShort(t), req)
		if err == nil || errors.Is(err, app.ErrProviderUnavailable) {
			t.Errorf("want a plain error, got %v", err)
		}
	}
	if called {
		t.Error("the gateway was called")
	}
}

func TestInitiateAnswers(t *testing.T) {
	h := start(t)
	cases := []struct {
		name string
		resp *providerv1.InitiateResponse
		want app.InitiateAnswer
	}{
		{"accepted", &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED, ProviderRef: "ch_9"},
			app.InitiateAnswer{Accepted: true, ProviderRef: "ch_9"}},
		{"declined for good", &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_DECLINED, DeclineCode: "insufficient_funds"},
			app.InitiateAnswer{DeclineCode: "insufficient_funds"}},
		{"declined, another provider may take it", &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_DECLINED, DeclineCode: "unsupported_instrument", RetryableElsewhere: true},
			app.InitiateAnswer{DeclineCode: "unsupported_instrument", RetryableElsewhere: true}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h.fake.mu.Lock()
			h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
				return c.resp, nil
			}
			h.fake.mu.Unlock()
			got, err := h.client.Initiate(ctxShort(t), initiateRequest())
			if err != nil {
				t.Fatalf("Initiate: %v", err)
			}
			if got != c.want {
				t.Errorf("got %+v, want %+v", got, c.want)
			}
		})
	}

	// An answer without a result this client knows says nothing about what
	// the provider did. It must not read as a decline.
	for _, result := range []providerv1.InitiateResult{providerv1.InitiateResult_INITIATE_RESULT_UNSPECIFIED, 99} {
		h.fake.mu.Lock()
		h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
			return &providerv1.InitiateResponse{Result: result, RetryableElsewhere: true}, nil
		}
		h.fake.mu.Unlock()
		_, err := h.client.Initiate(ctxShort(t), initiateRequest())
		if err == nil || errors.Is(err, app.ErrProviderUnavailable) || !errors.Is(err, ErrOutcomeUnknown) {
			t.Errorf("result %d: want outcome unknown, got %v", result, err)
		}
	}
}

func TestStatusAnswers(t *testing.T) {
	h := start(t)
	cases := []struct {
		status providerv1.AttemptStatus
		want   domain.ProviderStatus
	}{
		{providerv1.AttemptStatus_ATTEMPT_STATUS_NOT_FOUND, domain.StatusNotFound},
		{providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING, domain.StatusPending},
		{providerv1.AttemptStatus_ATTEMPT_STATUS_SUCCEEDED, domain.StatusSucceeded},
		{providerv1.AttemptStatus_ATTEMPT_STATUS_FAILED, domain.StatusFailed},
	}
	for _, c := range cases {
		h.fake.mu.Lock()
		h.fake.status = func(_ context.Context, r *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
			if r.GetAttemptId() != statusRequest().AttemptID || r.GetProvider() != "alpha" {
				return nil, status.Error(codes.InvalidArgument, "wrong request")
			}
			return &providerv1.GetStatusResponse{Status: c.status, ProviderRef: "ch_2", FailureCode: "declined"}, nil
		}
		h.fake.mu.Unlock()
		got, err := h.client.GetStatus(ctxShort(t), statusRequest())
		if err != nil {
			t.Fatalf("%s: %v", c.status, err)
		}
		if got.Status != c.want || got.ProviderRef != "ch_2" || got.FailureCode != "declined" {
			t.Errorf("%s: got %+v", c.status, got)
		}
	}

	// NOT_FOUND lets the saga fall back, so a status this client does not
	// know must never be read as one.
	for _, st := range []providerv1.AttemptStatus{providerv1.AttemptStatus_ATTEMPT_STATUS_UNSPECIFIED, 99} {
		h.fake.mu.Lock()
		h.fake.status = func(context.Context, *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
			return &providerv1.GetStatusResponse{Status: st}, nil
		}
		h.fake.mu.Unlock()
		_, err := h.client.GetStatus(ctxShort(t), statusRequest())
		if err == nil || errors.Is(err, app.ErrProviderUnavailable) {
			t.Errorf("status %d: want an error that is not provider unavailable, got %v", st, err)
		}
	}
}

func TestReadyAsksTheHealthService(t *testing.T) {
	h := start(t)
	if err := h.client.Ready(ctxShort(t)); err != nil {
		t.Fatalf("a serving gateway is ready: %v", err)
	}
	h.health.SetServingStatus(providerv1.GatewayService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_NOT_SERVING)
	if err := h.client.Ready(ctxShort(t)); err == nil {
		t.Fatal("a gateway that does not serve is not ready")
	}
	h.health.Shutdown()
	if err := h.client.Ready(ctxShort(t)); err == nil {
		t.Fatal("a gateway that shuts down is not ready")
	}
}

// Neither secret may end up in an error, and so in a log line.
func TestErrorsCarryNoSecrets(t *testing.T) {
	h := start(t)
	h.fake.initiate = func(context.Context, *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
		return nil, status.Error(codes.Internal, "boom")
	}
	_, err := h.client.Initiate(ctxShort(t), initiateRequest())
	if err == nil {
		t.Fatal("no error")
	}
	for _, secret := range []string{testToken, "tok_ok_4242424242"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("the error contains a secret: %v", err)
		}
	}
}

func TestNewChecksItsConfig(t *testing.T) {
	if _, err := New(Config{Token: testToken}); err == nil {
		t.Error("an empty address was accepted")
	}
	if _, err := New(Config{Addr: "localhost:1"}); err == nil {
		t.Error("an empty token was accepted")
	}
}
