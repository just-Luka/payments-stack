package grpcapi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	providerv1 "github.com/just-Luka/payments-stack/gen/provider/v1"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/grpcapi"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/metrics"
	"github.com/just-Luka/payments-stack/pspgw/internal/auth"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/alpha"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/bravo"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/providertest"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

const (
	token           = "test-token-0123456789"
	instrumentToken = "tok_ok_4f18a7c2"
	attemptID       = providertest.AttemptID
	paymentID       = providertest.PaymentID
)

// fakeProvider records what it was asked and answers as told.
type fakeProvider struct {
	name string

	mu       sync.Mutex
	started  []provider.InitiateRequest
	asked    []string
	initiate provider.InitiateResult
	status   provider.StatusResult
	err      error
	panics   bool
	// waits makes a call wait for the end of its context and note how
	// long the context said it had.
	waits   bool
	allowed time.Duration
}

func (f *fakeProvider) Name() string { return f.name }

func (f *fakeProvider) call(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.panics {
		panic("boom")
	}
	if f.waits {
		if at, ok := ctx.Deadline(); ok {
			f.allowed = time.Until(at)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", provider.ErrUnknown, ctx.Err())
		case <-time.After(10 * time.Second):
			// Fails the test instead of hanging it.
			return errors.New("the call was given no deadline")
		}
	}
	return f.err
}

func (f *fakeProvider) Initiate(ctx context.Context, req provider.InitiateRequest) (provider.InitiateResult, error) {
	if err := f.call(ctx); err != nil {
		return provider.InitiateResult{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, req)
	return f.initiate, nil
}

func (f *fakeProvider) Status(ctx context.Context, id string) (provider.StatusResult, error) {
	if err := f.call(ctx); err != nil {
		return provider.StatusResult{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, id)
	return f.status, nil
}

func (f *fakeProvider) ParseWebhook(http.Header, []byte, time.Time) (provider.Event, error) {
	return provider.Event{}, errors.New("not used by the gRPC adapter")
}

// call is one counted provider call.
type call struct {
	provider, call, outcome string
}

type fakeMetrics struct {
	mu    sync.Mutex
	calls []call
}

func (m *fakeMetrics) ProviderRequest(p, c, outcome string, _ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, call{p, c, outcome})
}

func (m *fakeMetrics) all() []call {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]call(nil), m.calls...)
}

type fixture struct {
	alpha   *fakeProvider
	bravo   *fakeProvider
	metrics *fakeMetrics
	conn    *grpc.ClientConn
	client  providerv1.GatewayServiceClient
	logs    *lockedBuffer
}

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

// newFixture serves the adapter over an in-memory connection.
func newFixture(t *testing.T, change ...func(*grpcapi.Config)) *fixture {
	t.Helper()
	verifier, err := auth.NewVerifier([]string{token})
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{
		alpha:   &fakeProvider{name: "alpha", initiate: provider.InitiateResult{Accepted: true, ProviderRef: "ch_1"}},
		bravo:   &fakeProvider{name: "bravo", initiate: provider.InitiateResult{Accepted: true, ProviderRef: "TX-1"}},
		metrics: &fakeMetrics{},
		logs:    &lockedBuffer{},
	}
	cfg := grpcapi.Config{
		Providers:       map[string]provider.Provider{"alpha": f.alpha, "bravo": f.bravo},
		Verifier:        verifier,
		Metrics:         f.metrics,
		Logger:          slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		ProviderTimeout: 5 * time.Second,
	}
	for _, c := range change {
		c(&cfg)
	}
	server, _, err := grpcapi.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}

	listener := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	f.conn, err = grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.conn.Close() })
	f.client = providerv1.NewGatewayServiceClient(f.conn)
	return f
}

func authed(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

func validInitiate() *providerv1.InitiateRequest {
	return &providerv1.InitiateRequest{
		AttemptId:       attemptID,
		PaymentId:       paymentID,
		Provider:        "alpha",
		Direction:       providerv1.Direction_DIRECTION_DEPOSIT,
		AmountMinor:     25000,
		Currency:        "EUR",
		Method:          providerv1.Method_METHOD_CARD,
		InstrumentToken: instrumentToken,
	}
}

func TestInitiateAccepted(t *testing.T) {
	f := newFixture(t)
	resp, err := f.client.Initiate(authed(context.Background()), validInitiate())
	if err != nil {
		t.Fatal(err)
	}
	want := &providerv1.InitiateResponse{Result: providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED, ProviderRef: "ch_1"}
	if !proto.Equal(resp, want) {
		t.Errorf("Initiate() = %v, want %v", resp, want)
	}
	wantReq := provider.InitiateRequest{
		AttemptID: attemptID, PaymentID: paymentID, Direction: provider.Deposit, AmountMinor: 25000,
		Currency: "EUR", Method: provider.Card, InstrumentToken: instrumentToken,
	}
	if len(f.alpha.started) != 1 || f.alpha.started[0] != wantReq {
		t.Errorf("the provider got %+v, want %+v", f.alpha.started, wantReq)
	}
	if len(f.bravo.started) != 0 {
		t.Error("the other provider was called")
	}
	if got := f.metrics.all(); len(got) != 1 || got[0] != (call{"alpha", metrics.CallInitiate, metrics.OutcomeAccepted}) {
		t.Errorf("counted %v", got)
	}
}

func TestInitiateDeclined(t *testing.T) {
	f := newFixture(t)
	f.bravo.initiate = provider.InitiateResult{ProviderRef: "TX-9", DeclineCode: provider.CodeUnsupportedInstrument, RetryableElsewhere: true}
	req := validInitiate()
	req.Provider = "bravo"
	resp, err := f.client.Initiate(authed(context.Background()), req)
	if err != nil {
		t.Fatal(err)
	}
	want := &providerv1.InitiateResponse{
		Result:             providerv1.InitiateResult_INITIATE_RESULT_DECLINED,
		ProviderRef:        "TX-9",
		DeclineCode:        "unsupported_instrument",
		RetryableElsewhere: true,
	}
	if !proto.Equal(resp, want) {
		t.Errorf("Initiate() = %v, want %v", resp, want)
	}
	if got := f.metrics.all(); len(got) != 1 || got[0] != (call{"bravo", metrics.CallInitiate, metrics.OutcomeDeclined}) {
		t.Errorf("counted %v", got)
	}
}

func TestInitiateMapsEveryEnumValue(t *testing.T) {
	f := newFixture(t)
	directions := map[providerv1.Direction]provider.Direction{
		providerv1.Direction_DIRECTION_DEPOSIT:    provider.Deposit,
		providerv1.Direction_DIRECTION_WITHDRAWAL: provider.Withdrawal,
	}
	methods := map[providerv1.Method]provider.Method{
		providerv1.Method_METHOD_CARD:          provider.Card,
		providerv1.Method_METHOD_BANK_TRANSFER: provider.BankTransfer,
		providerv1.Method_METHOD_EWALLET:       provider.EWallet,
	}
	// Every value of the proto enums but the zero must be mapped.
	if len(directions) != len(providerv1.Direction_name)-1 || len(methods) != len(providerv1.Method_name)-1 {
		t.Fatal("the proto file has enum values that this test does not know")
	}
	for wire, want := range directions {
		req := validInitiate()
		req.Direction = wire
		if _, err := f.client.Initiate(authed(context.Background()), req); err != nil {
			t.Fatalf("%v: %v", wire, err)
		}
		if got := f.alpha.started[len(f.alpha.started)-1].Direction; got != want {
			t.Errorf("%v became %v, want %v", wire, got, want)
		}
	}
	for wire, want := range methods {
		req := validInitiate()
		req.Method = wire
		if _, err := f.client.Initiate(authed(context.Background()), req); err != nil {
			t.Fatalf("%v: %v", wire, err)
		}
		if got := f.alpha.started[len(f.alpha.started)-1].Method; got != want {
			t.Errorf("%v became %v, want %v", wire, got, want)
		}
	}
}

func TestInitiateInvalidInput(t *testing.T) {
	tests := []struct {
		name   string
		change func(r *providerv1.InitiateRequest)
		field  string
	}{
		{"no attempt id", func(r *providerv1.InitiateRequest) { r.AttemptId = "" }, "attempt_id"},
		{"attempt id not a UUID", func(r *providerv1.InitiateRequest) { r.AttemptId = "attempt-1" }, "attempt_id"},
		{"attempt id with a newline", func(r *providerv1.InitiateRequest) { r.AttemptId = attemptID + "\n" }, "attempt_id"},
		{"no payment id", func(r *providerv1.InitiateRequest) { r.PaymentId = "" }, "payment_id"},
		{"payment id in braces", func(r *providerv1.InitiateRequest) { r.PaymentId = "{" + paymentID + "}" }, "payment_id"},
		{"no provider", func(r *providerv1.InitiateRequest) { r.Provider = "" }, "provider"},
		{"provider in upper case", func(r *providerv1.InitiateRequest) { r.Provider = "Alpha" }, "provider"},
		{"provider with a slash", func(r *providerv1.InitiateRequest) { r.Provider = "alpha/../bravo" }, "provider"},
		{"provider too long", func(r *providerv1.InitiateRequest) { r.Provider = strings.Repeat("a", 33) }, "provider"},
		{"no direction", func(r *providerv1.InitiateRequest) { r.Direction = providerv1.Direction_DIRECTION_UNSPECIFIED }, "direction"},
		{"direction out of range", func(r *providerv1.InitiateRequest) { r.Direction = 7 }, "direction"},
		{"amount zero", func(r *providerv1.InitiateRequest) { r.AmountMinor = 0 }, "amount_minor"},
		{"amount negative", func(r *providerv1.InitiateRequest) { r.AmountMinor = -1 }, "amount_minor"},
		{"no currency", func(r *providerv1.InitiateRequest) { r.Currency = "" }, "currency"},
		{"currency in lower case", func(r *providerv1.InitiateRequest) { r.Currency = "eur" }, "currency"},
		{"currency with four letters", func(r *providerv1.InitiateRequest) { r.Currency = "EURO" }, "currency"},
		{"no method", func(r *providerv1.InitiateRequest) { r.Method = providerv1.Method_METHOD_UNSPECIFIED }, "method"},
		{"method out of range", func(r *providerv1.InitiateRequest) { r.Method = 9 }, "method"},
		{"no instrument token", func(r *providerv1.InitiateRequest) { r.InstrumentToken = "" }, "instrument_token"},
		{"instrument token too short", func(r *providerv1.InitiateRequest) { r.InstrumentToken = "tok_ok_" }, "instrument_token"},
		{"instrument token too long", func(r *providerv1.InitiateRequest) { r.InstrumentToken = strings.Repeat("t", 129) }, "instrument_token"},
		// The first failing field is named.
		{"two fields wrong", func(r *providerv1.InitiateRequest) { r.Currency, r.AmountMinor = "eur", 0 }, "amount_minor"},
		// Input is checked before the provider is looked up.
		{"unknown provider and a wrong field", func(r *providerv1.InitiateRequest) { r.Provider, r.Currency = "charlie", "eur" }, "currency"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			req := validInitiate()
			tt.change(req)
			_, err := f.client.Initiate(authed(context.Background()), req)
			st := status.Convert(err)
			if st.Code() != codes.InvalidArgument {
				t.Fatalf("code = %v (%v), want InvalidArgument", st.Code(), err)
			}
			if field := violatedField(st); field != tt.field {
				t.Errorf("the detail names %q, want %q (message %q)", field, tt.field, st.Message())
			}
			if !strings.HasPrefix(st.Message(), tt.field+" ") {
				t.Errorf("message %q does not start with the field", st.Message())
			}
			if len(f.alpha.started)+len(f.bravo.started) != 0 || len(f.metrics.all()) != 0 {
				t.Error("a provider was called for an invalid request")
			}
		})
	}
}

func violatedField(st *status.Status) string {
	for _, detail := range st.Details() {
		if bad, ok := detail.(*errdetails.BadRequest); ok && len(bad.GetFieldViolations()) == 1 {
			return bad.GetFieldViolations()[0].GetField()
		}
	}
	return ""
}

func TestBoundsThatAreValid(t *testing.T) {
	f := newFixture(t)
	for name, change := range map[string]func(r *providerv1.InitiateRequest){
		"token of 8 characters":         func(r *providerv1.InitiateRequest) { r.InstrumentToken = "tok_ok_1" },
		"token of 128 characters":       func(r *providerv1.InitiateRequest) { r.InstrumentToken = strings.Repeat("t", 128) },
		"token of 128 two-byte letters": func(r *providerv1.InitiateRequest) { r.InstrumentToken = strings.Repeat("é", 128) },
		"the largest amount":            func(r *providerv1.InitiateRequest) { r.AmountMinor = 1<<63 - 1 },
		"the smallest amount":           func(r *providerv1.InitiateRequest) { r.AmountMinor = 1 },
	} {
		req := validInitiate()
		change(req)
		if _, err := f.client.Initiate(authed(context.Background()), req); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestIDsAreSentToTheProviderInLowerCase(t *testing.T) {
	f := newFixture(t)
	f.alpha.status = provider.StatusResult{Status: provider.Pending}
	req := validInitiate()
	req.AttemptId, req.PaymentId = strings.ToUpper(attemptID), strings.ToUpper(paymentID)
	if _, err := f.client.Initiate(authed(context.Background()), req); err != nil {
		t.Fatal(err)
	}
	// One attempt must have one idempotency key, however it was spelt.
	if got := f.alpha.started[0]; got.AttemptID != attemptID || got.PaymentID != paymentID {
		t.Errorf("the provider got attempt %q and payment %q", got.AttemptID, got.PaymentID)
	}
	if _, err := f.client.GetStatus(authed(context.Background()), &providerv1.GetStatusRequest{AttemptId: strings.ToUpper(attemptID), Provider: "alpha"}); err != nil {
		t.Fatal(err)
	}
	if f.alpha.asked[0] != attemptID {
		t.Errorf("the provider was asked for %q", f.alpha.asked[0])
	}
}

func TestUnknownProviderIsNotFound(t *testing.T) {
	f := newFixture(t)
	req := validInitiate()
	req.Provider = "charlie"
	if _, err := f.client.Initiate(authed(context.Background()), req); status.Code(err) != codes.NotFound {
		t.Errorf("Initiate: code = %v, want NotFound", status.Code(err))
	}
	_, err := f.client.GetStatus(authed(context.Background()), &providerv1.GetStatusRequest{AttemptId: attemptID, Provider: "charlie"})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetStatus: code = %v, want NotFound", status.Code(err))
	}
	if len(f.metrics.all()) != 0 {
		t.Error("a call was counted for a provider that does not exist")
	}
}

func TestProviderErrorsBecomeTheTwoCodesOfTheContract(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		code    codes.Code
		outcome string
	}{
		{"not taken", fmt.Errorf("%w: dial tcp 10.1.2.3:443: connection refused", provider.ErrNotTaken), codes.Unavailable, metrics.OutcomeUnavailable},
		{"unknown", fmt.Errorf("%w: read tcp 10.1.2.3:443: i/o timeout", provider.ErrUnknown), codes.DeadlineExceeded, metrics.OutcomeUnknown},
		// An error that says nothing about the request is not a promise
		// that the provider did not take it.
		{"an error of no kind", errors.New("something else at 10.1.2.3"), codes.DeadlineExceeded, metrics.OutcomeUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.alpha.err = tt.err

			var initiateTrailer, statusTrailer metadata.MD
			_, err := f.client.Initiate(authed(context.Background()), validInitiate(), grpc.Trailer(&initiateTrailer))
			if status.Code(err) != tt.code {
				t.Errorf("Initiate: code = %v, want %v", status.Code(err), tt.code)
			}
			_, statusErr := f.client.GetStatus(authed(context.Background()), &providerv1.GetStatusRequest{AttemptId: attemptID, Provider: "alpha"}, grpc.Trailer(&statusTrailer))
			if status.Code(statusErr) != tt.code {
				t.Errorf("GetStatus: code = %v, want %v", status.Code(statusErr), tt.code)
			}
			// The mark is what tells the caller that this UNAVAILABLE is the
			// gateway's own word. Nothing else may carry it.
			for call, trailer := range map[string]metadata.MD{"Initiate": initiateTrailer, "GetStatus": statusTrailer} {
				marked := slices.Equal(trailer.Get(grpcapi.NotTakenTrailer), []string{grpcapi.NotTaken})
				if want := tt.code == codes.Unavailable; marked != want {
					t.Errorf("%s: trailer %s = %v, marked as not taken = %v, want %v", call, grpcapi.NotTakenTrailer, trailer.Get(grpcapi.NotTakenTrailer), marked, want)
				}
			}
			// The cause may name hosts. It goes to the log, not to the caller.
			for _, e := range []error{err, statusErr} {
				if strings.Contains(status.Convert(e).Message(), "10.1.2.3") {
					t.Errorf("the message repeats the cause: %q", status.Convert(e).Message())
				}
			}
			if !strings.Contains(f.logs.String(), "10.1.2.3") {
				t.Error("the cause is not in the log")
			}
			want := []call{{"alpha", metrics.CallInitiate, tt.outcome}, {"alpha", metrics.CallStatus, tt.outcome}}
			if got := f.metrics.all(); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
				t.Errorf("counted %v, want %v", got, want)
			}
		})
	}
}

func TestGetStatus(t *testing.T) {
	tests := []struct {
		result  provider.StatusResult
		want    *providerv1.GetStatusResponse
		outcome string
	}{
		{provider.StatusResult{Status: provider.NotFound}, &providerv1.GetStatusResponse{Status: providerv1.AttemptStatus_ATTEMPT_STATUS_NOT_FOUND}, metrics.OutcomeNotFound},
		{provider.StatusResult{Status: provider.Pending, ProviderRef: "ch_1"}, &providerv1.GetStatusResponse{Status: providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING, ProviderRef: "ch_1"}, metrics.OutcomePending},
		{provider.StatusResult{Status: provider.Succeeded, ProviderRef: "ch_1"}, &providerv1.GetStatusResponse{Status: providerv1.AttemptStatus_ATTEMPT_STATUS_SUCCEEDED, ProviderRef: "ch_1"}, metrics.OutcomeSucceeded},
		{
			provider.StatusResult{Status: provider.Failed, ProviderRef: "ch_1", FailureCode: provider.CodeInsufficientFunds},
			&providerv1.GetStatusResponse{Status: providerv1.AttemptStatus_ATTEMPT_STATUS_FAILED, ProviderRef: "ch_1", FailureCode: "insufficient_funds"},
			metrics.OutcomeFailed,
		},
	}
	// Every value of the proto enum but the zero must be reachable.
	if len(tests) != len(providerv1.AttemptStatus_name)-1 {
		t.Fatal("the proto file has status values that this test does not know")
	}
	for _, tt := range tests {
		f := newFixture(t)
		f.alpha.status = tt.result
		resp, err := f.client.GetStatus(authed(context.Background()), &providerv1.GetStatusRequest{AttemptId: attemptID, Provider: "alpha"})
		if err != nil || !proto.Equal(resp, tt.want) {
			t.Errorf("GetStatus() = %v, %v; want %v", resp, err, tt.want)
		}
		if got := f.metrics.all(); len(got) != 1 || got[0] != (call{"alpha", metrics.CallStatus, tt.outcome}) {
			t.Errorf("counted %v, want outcome %s", got, tt.outcome)
		}
	}
}

func TestGetStatusWithoutAStatusIsUnknown(t *testing.T) {
	f := newFixture(t) // the fake answers with the zero status
	_, err := f.client.GetStatus(authed(context.Background()), &providerv1.GetStatusRequest{AttemptId: attemptID, Provider: "alpha"})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("code = %v, want DeadlineExceeded: an attempt of no status must not look like an answer", status.Code(err))
	}
}

func TestGetStatusInvalidInput(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		req   *providerv1.GetStatusRequest
		field string
	}{
		{&providerv1.GetStatusRequest{Provider: "alpha"}, "attempt_id"},
		{&providerv1.GetStatusRequest{AttemptId: "ch_000123", Provider: "alpha"}, "attempt_id"},
		{&providerv1.GetStatusRequest{AttemptId: attemptID}, "provider"},
		{&providerv1.GetStatusRequest{AttemptId: attemptID, Provider: "al pha"}, "provider"},
	}
	for _, tt := range tests {
		_, err := f.client.GetStatus(authed(context.Background()), tt.req)
		st := status.Convert(err)
		if st.Code() != codes.InvalidArgument || violatedField(st) != tt.field {
			t.Errorf("GetStatus(%v): code %v, field %q; want InvalidArgument for %q", tt.req, st.Code(), violatedField(st), tt.field)
		}
	}
	if len(f.alpha.asked) != 0 {
		t.Error("the provider was asked for an invalid request")
	}
}

func TestAuthentication(t *testing.T) {
	f := newFixture(t)
	tests := map[string][]string{
		"no token":          nil,
		"wrong token":       {"authorization", "Bearer wrong-token-0123456789"},
		"token alone":       {"authorization", token},
		"basic scheme":      {"authorization", "Basic " + token},
		"empty bearer":      {"authorization", "Bearer "},
		"two values":        {"authorization", "Bearer " + token, "authorization", "Bearer " + token},
		"token plus a char": {"authorization", "Bearer " + token + "x"},
	}
	for name, pairs := range tests {
		ctx := metadata.AppendToOutgoingContext(context.Background(), pairs...)
		if _, err := f.client.Initiate(ctx, validInitiate()); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: Initiate code = %v, want Unauthenticated", name, status.Code(err))
		}
		if _, err := f.client.GetStatus(ctx, &providerv1.GetStatusRequest{AttemptId: attemptID, Provider: "alpha"}); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: GetStatus code = %v, want Unauthenticated", name, status.Code(err))
		}
	}
	if len(f.alpha.started)+len(f.alpha.asked) != 0 {
		t.Error("a provider was called without a valid token")
	}
	// The scheme name is not case-sensitive.
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "bearer "+token)
	if _, err := f.client.Initiate(ctx, validInitiate()); err != nil {
		t.Errorf("lower-case scheme: %v", err)
	}
}

func TestAuthenticationComesBeforeValidation(t *testing.T) {
	f := newFixture(t)
	// Without a token nothing is said about the request, not even that
	// it is invalid or names a provider that does not exist.
	if _, err := f.client.Initiate(context.Background(), &providerv1.InitiateRequest{Provider: "charlie"}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("code = %v, want Unauthenticated", status.Code(err))
	}
}

func TestHealthCheckNeedsNoToken(t *testing.T) {
	f := newFixture(t)
	health := healthpb.NewHealthClient(f.conn)
	for _, service := range []string{"", "provider.v1.GatewayService"} {
		resp, err := health.Check(context.Background(), &healthpb.HealthCheckRequest{Service: service})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Errorf("Check(%q) = %v, %v; want SERVING", service, resp.GetStatus(), err)
		}
	}
	if _, err := health.Check(context.Background(), &healthpb.HealthCheckRequest{Service: "no.such.Service"}); status.Code(err) != codes.NotFound {
		t.Errorf("Check of an unknown service: code = %v, want NotFound", status.Code(err))
	}
}

func TestStreamsNeedAToken(t *testing.T) {
	f := newFixture(t)
	health := healthpb.NewHealthClient(f.conn)

	stream, err := health.Watch(context.Background(), &healthpb.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Errorf("Watch without a token: code = %v, want Unauthenticated", status.Code(err))
	}

	ctx, cancel := context.WithCancel(authed(context.Background()))
	defer cancel()
	stream, err = health.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := stream.Recv()
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("Watch with a token = %v, %v; want SERVING", resp.GetStatus(), err)
	}
}

func TestHealthListNeedsAToken(t *testing.T) {
	f := newFixture(t)
	health := healthpb.NewHealthClient(f.conn)
	if _, err := health.List(context.Background(), &healthpb.HealthListRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("List without a token: code = %v, want Unauthenticated", status.Code(err))
	}
	if _, err := health.List(authed(context.Background()), &healthpb.HealthListRequest{}); err != nil {
		t.Errorf("List with a token: %v", err)
	}
}

func TestReflectionIsNotServed(t *testing.T) {
	f := newFixture(t)
	for _, method := range []string{
		"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
	} {
		stream, err := f.conn.NewStream(authed(context.Background()), &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, method)
		if err == nil {
			err = stream.RecvMsg(&healthpb.HealthCheckResponse{})
		}
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: code = %v, want Unimplemented", method, status.Code(err))
		}
	}
}

func TestProviderCallIsBoundedByTheConfiguredTimeout(t *testing.T) {
	f := newFixture(t, func(c *grpcapi.Config) { c.ProviderTimeout = 150 * time.Millisecond })
	f.alpha.waits = true

	// The client sets no deadline of its own.
	start := time.Now()
	_, err := f.client.Initiate(authed(context.Background()), validInitiate())
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("code = %v, want DeadlineExceeded", status.Code(err))
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("the call took %v with a provider timeout of 150ms", elapsed)
	}
	if f.alpha.allowed <= 0 || f.alpha.allowed > 150*time.Millisecond {
		t.Errorf("the provider call was allowed %v, want at most 150ms", f.alpha.allowed)
	}
	if got := f.metrics.all(); len(got) != 1 || got[0].outcome != metrics.OutcomeUnknown {
		t.Errorf("counted %v, want one unknown outcome", got)
	}
}

func TestPanicBecomesInternal(t *testing.T) {
	f := newFixture(t)
	f.alpha.panics = true
	_, err := f.client.Initiate(authed(context.Background()), validInitiate())
	if status.Code(err) != codes.Internal || strings.Contains(status.Convert(err).Message(), "boom") {
		t.Errorf("error = %v, want Internal without the panic value", err)
	}
	// The server is still there.
	f.alpha.panics = false
	if _, err := f.client.Initiate(authed(context.Background()), validInitiate()); err != nil {
		t.Errorf("the call after a panic: %v", err)
	}
}

func TestOversizedMessageIsRefused(t *testing.T) {
	f := newFixture(t)
	req := validInitiate()
	req.InstrumentToken = strings.Repeat("t", 128<<10)
	if _, err := f.client.Initiate(authed(context.Background()), req); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("code = %v, want ResourceExhausted", status.Code(err))
	}
}

func TestLogsHoldNoTokens(t *testing.T) {
	f := newFixture(t)
	f.bravo.err = provider.ErrUnknown
	_, _ = f.client.Initiate(authed(context.Background()), validInitiate())
	req := validInitiate()
	req.Provider = "bravo"
	_, _ = f.client.Initiate(authed(context.Background()), req)
	_, _ = f.client.Initiate(context.Background(), validInitiate())

	logs := f.logs.String()
	if strings.Contains(logs, token) || strings.Contains(logs, instrumentToken) {
		t.Errorf("the log holds the bearer token or the instrument token:\n%s", logs)
	}
	if !strings.Contains(logs, `"method":"/provider.v1.GatewayService/Initiate"`) || !strings.Contains(logs, `"code":"OK"`) {
		t.Errorf("the log has no line for the call:\n%s", logs)
	}
	// A call without a token is logged at debug only: anyone can send those.
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		if strings.Contains(line, "Unauthenticated") && !strings.Contains(line, `"level":"DEBUG"`) {
			t.Errorf("an unauthenticated call is logged above debug: %s", line)
		}
	}
}

func TestNewServerChecksItsConfiguration(t *testing.T) {
	verifier, _ := auth.NewVerifier([]string{token})
	providers := map[string]provider.Provider{"alpha": &fakeProvider{name: "alpha"}}
	for name, cfg := range map[string]grpcapi.Config{
		"no providers": {Verifier: verifier, ProviderTimeout: time.Second},
		"no verifier":  {Providers: providers, ProviderTimeout: time.Second},
		"no timeout":   {Providers: providers, Verifier: verifier},
	} {
		if _, _, err := grpcapi.NewServer(cfg); err == nil {
			t.Errorf("%s: NewServer() = nil error", name)
		}
	}
}

// The adapters and the simulator behind the gRPC API: the two answers the
// payments core must never mix up, end to end.
func TestAgainstTheSimulator(t *testing.T) {
	s := providertest.Simulator(t, sim.Config{HangDuration: 30 * time.Second})
	a, err := alpha.New(alpha.Config{BaseURL: s.AlphaURL(), WebhookSecret: providertest.AlphaSecret})
	if err != nil {
		t.Fatal(err)
	}
	b, err := bravo.New(bravo.Config{BaseURL: s.BravoURL(), WebhookSecret: providertest.BravoSecret})
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, func(c *grpcapi.Config) {
		c.Providers = map[string]provider.Provider{"alpha": a, "bravo": b}
		c.ProviderTimeout = 200 * time.Millisecond
	})
	ctx := authed(context.Background())
	initiate := func(providerName, attempt, tokenPrefix string) (*providerv1.InitiateResponse, error) {
		req := validInitiate()
		req.Provider, req.AttemptId, req.InstrumentToken = providerName, attempt, tokenPrefix+"4f18a7c2"
		return f.client.Initiate(ctx, req)
	}
	getStatus := func(providerName, attempt string) providerv1.AttemptStatus {
		t.Helper()
		resp, err := f.client.GetStatus(ctx, &providerv1.GetStatusRequest{AttemptId: attempt, Provider: providerName})
		if err != nil {
			t.Fatalf("GetStatus(%s, %s): %v", providerName, attempt, err)
		}
		return resp.GetStatus()
	}
	attempt := func(n int) string { return fmt.Sprintf("5b0f6f0e-3d0a-4a53-9a51-%012d", n) }

	// Alpha is down: not taken, and alpha has never seen the attempt.
	if _, err := initiate("alpha", attempt(1), sim.TokenDown); status.Code(err) != codes.Unavailable {
		t.Errorf("tok_down_ at alpha: code = %v, want Unavailable", status.Code(err))
	}
	if got := getStatus("alpha", attempt(1)); got != providerv1.AttemptStatus_ATTEMPT_STATUS_NOT_FOUND {
		t.Errorf("tok_down_ at alpha: status = %v, want NOT_FOUND", got)
	}
	// The fallback: bravo takes the same payment under a new attempt id.
	if resp, err := initiate("bravo", attempt(2), sim.TokenDown); err != nil || resp.GetResult() != providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED {
		t.Errorf("tok_down_ at bravo = %v, %v; want accepted", resp, err)
	}

	// The provider takes the request and does not answer: unknown, and
	// the status query finds the payment done.
	for i, name := range []string{"alpha", "bravo"} {
		if _, err := initiate(name, attempt(3+i), sim.TokenHang); status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("tok_hang_ at %s: code = %v, want DeadlineExceeded", name, status.Code(err))
		}
		if got := getStatus(name, attempt(3+i)); got != providerv1.AttemptStatus_ATTEMPT_STATUS_SUCCEEDED {
			t.Errorf("tok_hang_ at %s: status = %v, want SUCCEEDED", name, got)
		}
	}

	// Not supported at alpha: declined, and another provider may succeed.
	resp, err := initiate("alpha", attempt(5), sim.TokenUnsupported)
	if err != nil || resp.GetResult() != providerv1.InitiateResult_INITIATE_RESULT_DECLINED || !resp.GetRetryableElsewhere() || resp.GetDeclineCode() != "unsupported_instrument" {
		t.Errorf("tok_unsupported_ at alpha = %v, %v", resp, err)
	}
	// The payment itself is refused: declined, and that is final.
	resp, err = initiate("bravo", attempt(6), sim.TokenDecline)
	if err != nil || resp.GetResult() != providerv1.InitiateResult_INITIATE_RESULT_DECLINED || resp.GetRetryableElsewhere() || resp.GetDeclineCode() != "insufficient_funds" {
		t.Errorf("tok_decline_ at bravo = %v, %v", resp, err)
	}
	if got := getStatus("bravo", attempt(6)); got != providerv1.AttemptStatus_ATTEMPT_STATUS_FAILED {
		t.Errorf("tok_decline_ at bravo: status = %v, want FAILED", got)
	}
}
