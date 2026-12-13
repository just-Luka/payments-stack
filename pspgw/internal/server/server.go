// Package server wires the gateway: the provider adapters, the Kafka
// publisher, the gRPC server and the HTTP server. The command runs it; so
// do the tests that need a whole gateway.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/grpcapi"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/kafkaout"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/metrics"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/webhook"
	"github.com/just-Luka/payments-stack/pspgw/internal/auth"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/alpha"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/bravo"
)

// MinSecretLength refuses webhook secrets short enough to guess. The
// secret is the only thing that tells a provider from anyone else.
const MinSecretLength = 16

const (
	httpReadTimeout = 10 * time.Second
	// answerMargin is the time left for writing an answer after the
	// longest wait for the broker.
	answerMargin = 5 * time.Second
)

// Config is everything the gateway needs to run.
type Config struct {
	HTTPAddr string
	GRPCAddr string
	// APITokens are the accepted bearer tokens. Never log them.
	APITokens []string
	// AlphaURL and BravoURL are the API roots of the providers.
	AlphaURL string
	BravoURL string
	// The webhook secrets, one per provider. Never log them.
	AlphaWebhookSecret string
	BravoWebhookSecret string
	KafkaBrokers       []string
	KafkaTopic         string
	// ProviderTimeout bounds one call to a provider.
	ProviderTimeout time.Duration
	// PublishTimeout bounds the wait for the broker's acknowledgement of
	// one event. At least kafkaout.MinDeliveryTimeout.
	PublishTimeout  time.Duration
	ShutdownTimeout time.Duration
	// DrainDelay is how long the gateway keeps serving after a stop
	// signal while /readyz already answers 503, so that a load balancer
	// can take it out of rotation first.
	DrainDelay time.Duration
}

// Options are the parts of the wiring that tests replace.
type Options struct {
	// Now is the gateway's clock. Default time.Now.
	Now func() time.Time
	// OnListening is called once both ports are open, with the addresses
	// that were bound.
	OnListening func(httpAddr, grpcAddr net.Addr)
}

// Run wires the gateway and serves until ctx is cancelled or a server
// fails.
//
// It does not wait for Kafka or for a provider at start: the clients
// connect on first use, and /readyz reports whether a broker answers and
// knows the topic. The gateway can so start in any order with the rest.
func Run(ctx context.Context, cfg Config, log *slog.Logger, opts Options) error {
	verifier, err := auth.NewVerifier(cfg.APITokens)
	if err != nil {
		return err
	}
	if len(cfg.AlphaWebhookSecret) < MinSecretLength || len(cfg.BravoWebhookSecret) < MinSecretLength {
		return fmt.Errorf("each webhook secret must have at least %d characters", MinSecretLength)
	}

	// One HTTP client for all providers; a call is bounded by its context.
	client := provider.NewHTTPClient()
	defer client.CloseIdleConnections()
	alphaProvider, err := alpha.New(alpha.Config{BaseURL: cfg.AlphaURL, WebhookSecret: cfg.AlphaWebhookSecret, HTTPClient: client})
	if err != nil {
		return err
	}
	bravoProvider, err := bravo.New(bravo.Config{BaseURL: cfg.BravoURL, WebhookSecret: cfg.BravoWebhookSecret, HTTPClient: client})
	if err != nil {
		return err
	}
	providers := map[string]provider.Provider{
		alphaProvider.Name(): alphaProvider,
		bravoProvider.Name(): bravoProvider,
	}

	kafkaClient, err := kafkaout.NewClient(kafkaout.Config{
		Brokers:         cfg.KafkaBrokers,
		DeliveryTimeout: cfg.PublishTimeout,
		Logger:          log,
	})
	if err != nil {
		return fmt.Errorf("kafka client: %w", err)
	}
	defer kafkaClient.Close()
	publisher := kafkaout.New(kafkaClient, cfg.KafkaTopic)
	meter := metrics.New(alphaProvider.Name(), bravoProvider.Name())

	api, err := webhook.New(webhook.Config{
		Providers:      providers,
		Publisher:      publisher,
		PublishTimeout: cfg.PublishTimeout,
		Metrics:        meter,
		MetricsHandler: meter.Handler(),
		// Only Kafka: a provider that is down is what UNAVAILABLE is for,
		// and no reason to take the gateway out of rotation.
		Checks: []webhook.Check{{Name: "kafka", Ping: publisher.Ready}},
		Now:    opts.Now,
		Logger: log,
	})
	if err != nil {
		return err
	}
	grpcServer, grpcHealth, err := grpcapi.NewServer(grpcapi.Config{
		Providers:       providers,
		Verifier:        verifier,
		Metrics:         meter,
		Logger:          log,
		ProviderTimeout: cfg.ProviderTimeout,
	})
	if err != nil {
		return err
	}

	httpListener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen for HTTP: %w", err)
	}
	grpcListener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		_ = httpListener.Close()
		return fmt.Errorf("listen for gRPC: %w", err)
	}

	httpServer := &http.Server{
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       httpReadTimeout,
		// The clock of WriteTimeout starts when the request's header has
		// been read. It must outlast the slowest webhook, or the provider
		// gets a closed connection instead of the 503 that tells it to
		// send again: the body may take up to ReadTimeout, the publish
		// up to PublishTimeout.
		WriteTimeout:   httpReadTimeout + cfg.PublishTimeout + answerMargin,
		IdleTimeout:    60 * time.Second,
		MaxHeaderBytes: 16 << 10,
		// net/http reports broken connections and the like here. Without
		// this it would write plain text into the JSON log.
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	serveErr := make(chan error, 2)
	go func() { serveErr <- httpServer.Serve(httpListener) }()
	go func() { serveErr <- grpcServer.Serve(grpcListener) }()

	log.InfoContext(ctx, "pspgw started",
		slog.String("http_addr", httpListener.Addr().String()),
		slog.String("grpc_addr", grpcListener.Addr().String()),
		slog.String("alpha_url", cfg.AlphaURL),
		slog.String("bravo_url", cfg.BravoURL),
		slog.Any("kafka_brokers", cfg.KafkaBrokers),
		slog.String("kafka_topic", cfg.KafkaTopic),
		// As text: a JSON log writes a duration as a count of nanoseconds.
		slog.String("provider_timeout", cfg.ProviderTimeout.String()),
		slog.String("publish_timeout", cfg.PublishTimeout.String()),
		slog.Int("api_tokens", len(cfg.APITokens)),
	)
	if opts.OnListening != nil {
		opts.OnListening(httpListener.Addr(), grpcListener.Addr())
	}

	var failed error
	select {
	case <-ctx.Done():
		log.InfoContext(ctx, "stop signal received; shutting down")
	case failed = <-serveErr:
		// A server only returns on its own when it failed.
		log.ErrorContext(ctx, "a server stopped unexpectedly", slog.Any("error", failed))
	}

	// Tell load balancers first, then stop taking new requests and let
	// the ones in flight finish: a call to a provider ends with its
	// answer or its time limit, a webhook with the broker's.
	api.StartDraining()
	grpcHealth.Shutdown()
	if failed == nil {
		time.Sleep(cfg.DrainDelay)
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()

	grpcStopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(grpcStopped)
	}()
	shutdownErr := httpServer.Shutdown(shutdownCtx)
	select {
	case <-grpcStopped:
	case <-shutdownCtx.Done():
		grpcServer.Stop() // calls still running are cut off
		<-grpcStopped
		shutdownErr = errors.Join(shutdownErr, errors.New("gRPC calls did not finish before the shutdown timeout"))
	}

	if failed != nil {
		return errors.Join(failed, shutdownErr)
	}
	if shutdownErr != nil {
		return fmt.Errorf("shutdown: %w", shutdownErr)
	}
	log.InfoContext(ctx, "pspgw stopped")
	return nil
}
