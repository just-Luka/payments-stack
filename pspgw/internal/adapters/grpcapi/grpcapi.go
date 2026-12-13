// Package grpcapi is the gRPC adapter for provider.v1.GatewayService.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	providerv1 "github.com/just-Luka/payments-stack/gen/provider/v1"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/metrics"
	"github.com/just-Luka/payments-stack/pspgw/internal/auth"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
)

// maxMessageBytes is far more than a valid request needs (under 1 KiB).
const maxMessageBytes = 64 << 10

// Limits on what one connection may hold open. Without them a client can
// keep any number of streams and idle connections alive at no cost to
// itself.
const (
	maxConcurrentStreams = 100
	maxHeaderListBytes   = 16 << 10
	// connectionTimeout bounds the HTTP/2 handshake of a new connection.
	connectionTimeout = 10 * time.Second
	// A connection without calls is closed after maxConnectionIdle. A
	// connection that does not answer a ping within keepaliveTimeout is
	// closed too; pings go out after keepaliveTime of silence.
	maxConnectionIdle = 5 * time.Minute
	keepaliveTime     = time.Minute
	keepaliveTimeout  = 20 * time.Second
	// A client may send its own pings no more often than this.
	minClientPingInterval = 30 * time.Second
)

// The standard health service. Only Check is open without a token: probes
// have none. Watch is a stream that stays open, so it needs a token like
// every other call.
const (
	healthPrefix = "/grpc.health.v1.Health/"
	healthCheck  = healthPrefix + "Check"
)

// Limits of the instrument token, the same as at the payments API.
const (
	minTokenLength = 8
	maxTokenLength = 128
)

// answerMargin is the time left for writing an answer after the slowest
// call to a provider.
const answerMargin = 2 * time.Second

// The gateway puts this trailer on the UNAVAILABLE that is its own word,
// "the provider did not take the request", and on nothing else. The gRPC
// library on the caller's side makes up UNAVAILABLE too, for a connection
// that broke in the middle of a call, and so can a proxy between the two.
// Neither can add this trailer, so the caller falls back to another
// provider only when it sees it.
const (
	NotTakenTrailer = "x-pspgw-status"
	NotTaken        = "not-taken"
)

// Metrics is what the adapter reports.
type Metrics interface {
	ProviderRequest(provider, call, outcome string, d time.Duration)
}

// Config is what the adapter needs. Providers, Verifier and
// ProviderTimeout are required.
type Config struct {
	// Providers by name.
	Providers map[string]provider.Provider
	Verifier  *auth.Verifier
	Metrics   Metrics
	Logger    *slog.Logger
	// ProviderTimeout bounds one call to a provider. When it passes after
	// the request went out, the outcome is unknown.
	ProviderTimeout time.Duration
}

// NewServer returns a gRPC server with the gateway service and the
// standard health service registered. The health server is returned so
// that the caller can mark the service as not serving before it stops.
// Server reflection is not registered: the API is described by the proto
// file, and a caller without it has no business here.
func NewServer(cfg Config) (*grpc.Server, *health.Server, error) {
	if len(cfg.Providers) == 0 || cfg.Verifier == nil {
		return nil, nil, errors.New("grpcapi: providers and verifier are required")
	}
	if cfg.ProviderTimeout <= 0 {
		return nil, nil, errors.New("grpcapi: the provider timeout must be positive")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Metrics == nil {
		cfg.Metrics = noMetrics{}
	}
	i := interceptors{verifier: cfg.Verifier, log: cfg.Logger, timeout: cfg.ProviderTimeout + answerMargin}

	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxHeaderListSize(maxHeaderListBytes),
		grpc.MaxConcurrentStreams(maxConcurrentStreams),
		grpc.ConnectionTimeout(connectionTimeout),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle: maxConnectionIdle,
			Time:              keepaliveTime,
			Timeout:           keepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             minClientPingInterval,
			PermitWithoutStream: true,
		}),
		// Outermost first: log every call, turn panics into INTERNAL,
		// check the token, then start the clock of the call.
		grpc.ChainUnaryInterceptor(i.logUnary, i.recoverUnary, i.authUnary, i.deadlineUnary),
		grpc.ChainStreamInterceptor(i.logStream, i.authStream),
	)
	providerv1.RegisterGatewayServiceServer(server, &service{
		providers: cfg.Providers,
		metrics:   cfg.Metrics,
		log:       cfg.Logger,
		timeout:   cfg.ProviderTimeout,
	})

	healthServer := health.NewServer()
	healthServer.SetServingStatus(providerv1.GatewayService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)
	return server, healthServer, nil
}

type noMetrics struct{}

func (noMetrics) ProviderRequest(string, string, string, time.Duration) {}

type service struct {
	providerv1.UnimplementedGatewayServiceServer
	providers map[string]provider.Provider
	metrics   Metrics
	log       *slog.Logger
	timeout   time.Duration
}

// Initiate implements provider.v1.GatewayService.
func (s *service) Initiate(ctx context.Context, req *providerv1.InitiateRequest) (*providerv1.InitiateResponse, error) {
	in, err := toInitiate(req)
	if err != nil {
		return nil, err
	}
	p, ok := s.providers[req.GetProvider()]
	if !ok {
		return nil, unknownProvider()
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	result, err := p.Initiate(ctx, in)
	elapsed := time.Since(start)

	if err != nil {
		s.metrics.ProviderRequest(p.Name(), metrics.CallInitiate, failureOutcome(err), elapsed)
		return nil, s.toStatus(ctx, p.Name(), metrics.CallInitiate, in.AttemptID, err)
	}
	if result.Accepted {
		s.metrics.ProviderRequest(p.Name(), metrics.CallInitiate, metrics.OutcomeAccepted, elapsed)
		return &providerv1.InitiateResponse{
			Result:      providerv1.InitiateResult_INITIATE_RESULT_ACCEPTED,
			ProviderRef: result.ProviderRef,
		}, nil
	}
	s.metrics.ProviderRequest(p.Name(), metrics.CallInitiate, metrics.OutcomeDeclined, elapsed)
	return &providerv1.InitiateResponse{
		Result:             providerv1.InitiateResult_INITIATE_RESULT_DECLINED,
		ProviderRef:        result.ProviderRef,
		DeclineCode:        result.DeclineCode,
		RetryableElsewhere: result.RetryableElsewhere,
	}, nil
}

// GetStatus implements provider.v1.GatewayService.
func (s *service) GetStatus(ctx context.Context, req *providerv1.GetStatusRequest) (*providerv1.GetStatusResponse, error) {
	attemptID, ok := provider.NormaliseUUID(req.GetAttemptId())
	if !ok {
		return nil, invalid("attempt_id", "must be a UUID")
	}
	if !providerName.MatchString(req.GetProvider()) {
		return nil, invalid("provider", "must be a provider name such as alpha")
	}
	p, ok := s.providers[req.GetProvider()]
	if !ok {
		return nil, unknownProvider()
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	result, err := p.Status(ctx, attemptID)
	elapsed := time.Since(start)

	if err != nil {
		s.metrics.ProviderRequest(p.Name(), metrics.CallStatus, failureOutcome(err), elapsed)
		return nil, s.toStatus(ctx, p.Name(), metrics.CallStatus, attemptID, err)
	}
	wire, known := attemptStatuses[result.Status]
	if !known {
		// An adapter that returns no status has a bug. Nothing is known
		// about the attempt, and the caller must hear exactly that.
		s.metrics.ProviderRequest(p.Name(), metrics.CallStatus, metrics.OutcomeUnknown, elapsed)
		return nil, s.toStatus(ctx, p.Name(), metrics.CallStatus, attemptID, provider.ErrUnknown)
	}
	s.metrics.ProviderRequest(p.Name(), metrics.CallStatus, statusOutcomes[result.Status], elapsed)
	return &providerv1.GetStatusResponse{
		Status:      wire,
		ProviderRef: result.ProviderRef,
		FailureCode: result.FailureCode,
	}, nil
}

var (
	providerName    = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

var directions = map[providerv1.Direction]provider.Direction{
	providerv1.Direction_DIRECTION_DEPOSIT:    provider.Deposit,
	providerv1.Direction_DIRECTION_WITHDRAWAL: provider.Withdrawal,
}

var methods = map[providerv1.Method]provider.Method{
	providerv1.Method_METHOD_CARD:          provider.Card,
	providerv1.Method_METHOD_BANK_TRANSFER: provider.BankTransfer,
	providerv1.Method_METHOD_EWALLET:       provider.EWallet,
}

var attemptStatuses = map[provider.AttemptStatus]providerv1.AttemptStatus{
	provider.NotFound:  providerv1.AttemptStatus_ATTEMPT_STATUS_NOT_FOUND,
	provider.Pending:   providerv1.AttemptStatus_ATTEMPT_STATUS_PENDING,
	provider.Succeeded: providerv1.AttemptStatus_ATTEMPT_STATUS_SUCCEEDED,
	provider.Failed:    providerv1.AttemptStatus_ATTEMPT_STATUS_FAILED,
}

var statusOutcomes = map[provider.AttemptStatus]string{
	provider.NotFound:  metrics.OutcomeNotFound,
	provider.Pending:   metrics.OutcomePending,
	provider.Succeeded: metrics.OutcomeSucceeded,
	provider.Failed:    metrics.OutcomeFailed,
}

// toInitiate checks a request, field by field in the order of the proto
// file, and names the first field that fails.
func toInitiate(req *providerv1.InitiateRequest) (provider.InitiateRequest, error) {
	in := provider.InitiateRequest{
		AmountMinor:     req.GetAmountMinor(),
		Currency:        req.GetCurrency(),
		InstrumentToken: req.GetInstrumentToken(),
	}
	var ok bool
	if in.AttemptID, ok = provider.NormaliseUUID(req.GetAttemptId()); !ok {
		return in, invalid("attempt_id", "must be a UUID")
	}
	if in.PaymentID, ok = provider.NormaliseUUID(req.GetPaymentId()); !ok {
		return in, invalid("payment_id", "must be a UUID")
	}
	if !providerName.MatchString(req.GetProvider()) {
		return in, invalid("provider", "must be a provider name such as alpha")
	}
	if in.Direction, ok = directions[req.GetDirection()]; !ok {
		return in, invalid("direction", "must be DIRECTION_DEPOSIT or DIRECTION_WITHDRAWAL")
	}
	if in.AmountMinor <= 0 {
		return in, invalid("amount_minor", "must be greater than 0")
	}
	if !currencyPattern.MatchString(in.Currency) {
		return in, invalid("currency", "must be three upper-case letters")
	}
	if in.Method, ok = methods[req.GetMethod()]; !ok {
		return in, invalid("method", "must be METHOD_CARD, METHOD_BANK_TRANSFER or METHOD_EWALLET")
	}
	if n := utf8.RuneCountInString(in.InstrumentToken); n < minTokenLength || n > maxTokenLength {
		return in, invalid("instrument_token", "must have 8 to 128 characters")
	}
	return in, nil
}

// invalid builds INVALID_ARGUMENT. The failing field also travels as a
// standard detail, so that clients need not parse the message.
func invalid(field, reason string) error {
	st := status.New(codes.InvalidArgument, field+" "+reason)
	detailed, err := st.WithDetails(&errdetails.BadRequest{
		FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: field, Description: reason}},
	})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
}

func unknownProvider() error {
	return status.Error(codes.NotFound, "unknown provider")
}

func failureOutcome(err error) string {
	if provider.IsNotTaken(err) {
		return metrics.OutcomeUnavailable
	}
	return metrics.OutcomeUnknown
}

// toStatus maps a failed call to the two codes the payments core tells
// apart. UNAVAILABLE with the trailer NotTakenTrailer promises that the
// provider did not take the request.
// Everything else is DEADLINE_EXCEEDED, whatever went wrong and however
// long it took: the outcome is unknown and only a status query can tell.
//
// The cause stays in the log; it may name hosts.
func (s *service) toStatus(ctx context.Context, name, call, attemptID string, err error) error {
	notTaken := provider.IsNotTaken(err)
	s.log.WarnContext(ctx, "provider call failed",
		slog.String("provider", name),
		slog.String("call", call),
		slog.String("attempt_id", attemptID),
		slog.Bool("not_taken", notTaken),
		slog.Any("error", err),
	)
	if notTaken {
		// Without the mark the caller reads this answer as unknown, which
		// is the safe side, so a mark that cannot be set is only logged.
		if err := grpc.SetTrailer(ctx, metadata.Pairs(NotTakenTrailer, NotTaken)); err != nil {
			s.log.ErrorContext(ctx, "the not-taken mark could not be set", slog.Any("error", err))
		}
		return status.Error(codes.Unavailable, "the provider did not take the request; safe to retry or to use another provider")
	}
	return status.Error(codes.DeadlineExceeded, "the outcome at the provider is unknown; ask GetStatus")
}

type interceptors struct {
	verifier *auth.Verifier
	log      *slog.Logger
	timeout  time.Duration
}

func (i interceptors) authorized(ctx context.Context, method string) error {
	if method == healthCheck {
		return nil
	}
	header := ""
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if values := md.Get("authorization"); len(values) == 1 {
			header = values[0]
		}
	}
	if !i.verifier.VerifyHeader(header) {
		return status.Error(codes.Unauthenticated, "a valid bearer token is required")
	}
	return nil
}

func (i interceptors) authUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := i.authorized(ctx, info.FullMethod); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

// authStream covers streaming methods: the health service's Watch today,
// and any method added later, which must not be open by default.
func (i interceptors) authStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if err := i.authorized(ss.Context(), info.FullMethod); err != nil {
		return err
	}
	return handler(srv, ss)
}

// deadlineUnary gives every call a deadline, also when the client set
// none. The call to the provider has its own, shorter limit; this one
// covers everything else in the call that waits on the context.
func (i interceptors) deadlineUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, i.timeout)
	defer cancel()
	return handler(ctx, req)
}

// recoverUnary turns a panic into INTERNAL. For the caller that is "any
// other error": the outcome is unknown, which is true after a panic.
func (i interceptors) recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if v := recover(); v != nil {
			i.log.ErrorContext(ctx, "panic in handler", slog.String("method", info.FullMethod), slog.Any("panic", v))
			resp, err = nil, status.Error(codes.Internal, "internal error")
		}
	}()
	return handler(ctx, req)
}

// logUnary writes one line per call. Metadata and messages are never
// logged: they hold the token of the caller and of the instrument.
func (i interceptors) logUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	i.logCall(ctx, info.FullMethod, err, start)
	return resp, err
}

// logStream writes one line per stream, when it ends.
func (i interceptors) logStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	start := time.Now()
	err := handler(srv, ss)
	i.logCall(ss.Context(), info.FullMethod, err, start)
	return err
}

func (i interceptors) logCall(ctx context.Context, method string, err error, start time.Time) {
	code := status.Code(err)
	level := slog.LevelInfo
	switch {
	case strings.HasPrefix(method, healthPrefix):
		level = slog.LevelDebug // probes arrive every few seconds
	case code == codes.Unauthenticated:
		// Anyone can send these, in any number. They must not be able to
		// fill the log.
		level = slog.LevelDebug
	case code == codes.Internal || code == codes.Unknown:
		level = slog.LevelError
	case code == codes.Unavailable || code == codes.DeadlineExceeded:
		level = slog.LevelWarn
	}
	i.log.Log(ctx, level, "grpc request",
		slog.String("method", method),
		slog.String("code", code.String()),
		slog.Int64("duration_us", time.Since(start).Microseconds()),
	)
}
