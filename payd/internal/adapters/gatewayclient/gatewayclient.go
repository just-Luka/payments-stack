// Package gatewayclient calls the provider gateway over gRPC. It is the
// ProviderGateway of the payments core.
//
// The one thing the saga depends on is how a failed call is read. The
// gateway's contract says: UNAVAILABLE means the provider did not take the
// request; every other failure means the outcome is unknown. The gateway
// is not the only one that can produce UNAVAILABLE: the gRPC library
// reports a connection that broke in the middle of a call with the same
// code, and then the gateway may already have passed the request on. So
// the gateway marks its own UNAVAILABLE with a trailer, and this client
// believes no other. See classify.
package gatewayclient

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	providerv1 "github.com/just-Luka/payments-stack/gen/provider/v1"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// DefaultTimeout bounds a call whose context has no deadline of its own.
const DefaultTimeout = 10 * time.Second

// maxMessageBytes is far more than an answer of the gateway needs.
const maxMessageBytes = 64 << 10

// ErrOutcomeUnknown marks a call that got no usable answer and may have
// reached the provider. It is never app.ErrProviderUnavailable.
var ErrOutcomeUnknown = errors.New("the outcome at the provider is unknown")

// The gateway's mark on its own UNAVAILABLE: a trailer that only the
// gateway sets, and only when the provider did not take the request.
const (
	notTakenTrailer = "x-pspgw-status"
	notTakenValue   = "not-taken"
)

// Config is what the client needs.
type Config struct {
	// Addr is the gateway's gRPC address, host:port.
	Addr string
	// Token is the bearer token the gateway expects. Never log it.
	Token string
	// Timeout bounds a call whose context has no deadline. Default
	// DefaultTimeout.
	Timeout time.Duration
	// DialOptions are added after the client's own. Tests use them to
	// reach a server in memory.
	DialOptions []grpc.DialOption
}

// Client is a connection to the gateway. It is safe for concurrent use.
type Client struct {
	conn    *grpc.ClientConn
	gateway providerv1.GatewayServiceClient
	health  healthpb.HealthClient
	timeout time.Duration
}

// New builds the client. It does not connect: the first call does, and
// the connection is rebuilt by itself after it broke.
func New(cfg Config) (*Client, error) {
	if cfg.Addr == "" {
		return nil, errors.New("gatewayclient: the gateway address is required")
	}
	if cfg.Token == "" {
		return nil, errors.New("gatewayclient: the gateway token is required")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	// The gateway speaks plain HTTP/2; the two run in one private network.
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(bearer(cfg.Token)),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes)),
		// No call is ever sent twice by the library: whether a repeat is
		// safe is the saga's decision, and it needs to see every failure.
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		// The library's default waits up to two minutes between tries
		// to connect. A gateway that came back should be found sooner.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  200 * time.Millisecond,
				Multiplier: 1.6,
				Jitter:     0.2,
				MaxDelay:   5 * time.Second,
			},
			MinConnectTimeout: 5 * time.Second,
		}),
		// Notice a dead connection during a call. The gateway allows a
		// ping every 30 seconds at most.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:    time.Minute,
			Timeout: 20 * time.Second,
		}),
	}
	opts = append(opts, cfg.DialOptions...)
	conn, err := grpc.NewClient(cfg.Addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("gatewayclient: %w", err)
	}
	return &Client{
		conn:    conn,
		gateway: providerv1.NewGatewayServiceClient(conn),
		health:  healthpb.NewHealthClient(conn),
		timeout: cfg.Timeout,
	}, nil
}

// Close ends the connection. Calls in flight fail.
func (c *Client) Close() error { return c.conn.Close() }

// bearer puts the token on every call, as the only value of the key.
func bearer(token string) grpc.UnaryClientInterceptor {
	value := "Bearer " + token
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		md = md.Copy()
		md.Set("authorization", value)
		return invoker(metadata.NewOutgoingContext(ctx, md), method, req, reply, cc, opts...)
	}
}

// trace is what the library reports about one call besides its error.
type trace struct {
	peer    peer.Peer
	trailer metadata.MD
}

func (t *trace) options() []grpc.CallOption {
	return []grpc.CallOption{grpc.Peer(&t.peer), grpc.Trailer(&t.trailer)}
}

// sent reports whether the call was given to a connection. Without one
// the request never left this process.
func (t *trace) sent() bool { return t.peer.Addr != nil }

// notTaken reports whether the answer carries the gateway's mark. Only a
// trailer counts. Trailers come with the status, at the end of an answer;
// the library never makes one up, and an answer that was cut after its
// headers has none, whatever the headers held.
func (t *trace) notTaken() bool {
	return slices.Equal(t.trailer.Get(notTakenTrailer), []string{notTakenValue})
}

// classify turns the failure of a call into the saga's two kinds.
//
// app.ErrProviderUnavailable, "the provider did not take the request", is
// returned only for the status UNAVAILABLE, and only when one of two
// things is certain:
//
//   - the gateway itself answered UNAVAILABLE and marked it, which is its
//     promise that the provider took nothing, or
//   - the call was never sent, because there was no connection to the
//     gateway.
//
// An UNAVAILABLE without the mark proves nothing. The library reports a
// connection that broke after the call was sent with this code, also when
// the gateway had begun its answer and was about to say ACCEPTED. A proxy
// between the two services can answer it as well. That, like every other
// failure, is ErrOutcomeUnknown, and the saga asks for the status before
// anything else.
func classify(call string, err error, t *trace) error {
	st, _ := status.FromError(err)
	if st.Code() == codes.Unavailable && (t.notTaken() || !t.sent()) {
		return fmt.Errorf("gatewayclient: %s: %w: %s", call, app.ErrProviderUnavailable, st.Message())
	}
	return fmt.Errorf("gatewayclient: %s: %w: %s: %s", call, ErrOutcomeUnknown, st.Code(), st.Message())
}

// withTimeout gives a call a deadline if its context has none.
func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}

// Initiate implements app.ProviderGateway.
func (c *Client) Initiate(ctx context.Context, r app.InitiateRequest) (app.InitiateAnswer, error) {
	req := &providerv1.InitiateRequest{
		AttemptId:       r.AttemptID,
		PaymentId:       r.PaymentID,
		Provider:        r.Provider,
		AmountMinor:     r.AmountMinor,
		Currency:        r.Currency,
		InstrumentToken: r.InstrumentToken.Reveal(),
	}
	switch r.Direction {
	case domain.Deposit:
		req.Direction = providerv1.Direction_DIRECTION_DEPOSIT
	case domain.Withdrawal:
		req.Direction = providerv1.Direction_DIRECTION_WITHDRAWAL
	default:
		// Nothing was sent, but this is not "the provider is unavailable":
		// a retry would fail the same way.
		return app.InitiateAnswer{}, fmt.Errorf("gatewayclient: initiate: unknown direction %q", r.Direction)
	}
	switch r.Method {
	case domain.Card:
		req.Method = providerv1.Method_METHOD_CARD
	case domain.BankTransfer:
		req.Method = providerv1.Method_METHOD_BANK_TRANSFER
	case domain.EWallet:
		req.Method = providerv1.Method_METHOD_EWALLET
	default:
		return app.InitiateAnswer{}, fmt.Errorf("gatewayclient: initiate: unknown method %q", r.Method)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	var t trace
	resp, err := c.gateway.Initiate(ctx, req, t.options()...)
	if err != nil {
		return app.InitiateAnswer{}, classify("initiate", err, &t)
	}
	switch resp.GetResult() {
	case providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED:
		return app.InitiateAnswer{Accepted: true, ProviderRef: resp.GetProviderRef()}, nil
	case providerv1.InitiateResult_INITIATE_RESULT_DECLINED:
		return app.InitiateAnswer{
			ProviderRef:        resp.GetProviderRef(),
			DeclineCode:        resp.GetDeclineCode(),
			RetryableElsewhere: resp.GetRetryableElsewhere(),
		}, nil
	default:
		// An answer this client cannot read says nothing about what the
		// provider did.
		return app.InitiateAnswer{}, fmt.Errorf("gatewayclient: initiate: %w: the gateway answered with result %d", ErrOutcomeUnknown, resp.GetResult())
	}
}

// GetStatus implements app.ProviderGateway.
func (c *Client) GetStatus(ctx context.Context, r app.StatusRequest) (app.StatusAnswer, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	var t trace
	resp, err := c.gateway.GetStatus(ctx, &providerv1.GetStatusRequest{AttemptId: r.AttemptID, Provider: r.Provider}, t.options()...)
	if err != nil {
		return app.StatusAnswer{}, classify("get status", err, &t)
	}
	answer := app.StatusAnswer{ProviderRef: resp.GetProviderRef(), FailureCode: resp.GetFailureCode()}
	switch resp.GetStatus() {
	case providerv1.AttemptStatus_ATTEMPT_STATUS_NOT_FOUND:
		answer.Status = domain.StatusNotFound
	case providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING:
		answer.Status = domain.StatusPending
	case providerv1.AttemptStatus_ATTEMPT_STATUS_SUCCEEDED:
		answer.Status = domain.StatusSucceeded
	case providerv1.AttemptStatus_ATTEMPT_STATUS_FAILED:
		answer.Status = domain.StatusFailed
	default:
		return app.StatusAnswer{}, fmt.Errorf("gatewayclient: get status: %w: the gateway answered with status %d", ErrOutcomeUnknown, resp.GetStatus())
	}
	return answer, nil
}

// Ready reports whether the gateway answers and says that it serves. The
// health check needs no token; sending one does no harm.
func (c *Client) Ready(ctx context.Context) error {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{Service: providerv1.GatewayService_ServiceDesc.ServiceName})
	if err != nil {
		st, _ := status.FromError(err)
		return fmt.Errorf("gatewayclient: health check: %s: %s", st.Code(), st.Message())
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("gatewayclient: the gateway reports %s", resp.GetStatus())
	}
	return nil
}
