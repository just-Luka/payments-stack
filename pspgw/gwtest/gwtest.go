// Package gwtest starts a whole gateway inside a test process: the same
// wiring as the command, on free local ports. It is test support for the
// tests of this module that need a real gateway between themselves and the
// provider simulator. No service binary imports it.
package gwtest

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/kafkaout"
	"github.com/just-Luka/payments-stack/pspgw/internal/server"
)

// Token is the bearer token of a gateway started without one.
const Token = "gwtest-token-0123456789"

// Config configures a test gateway. The URLs, the secrets and the brokers
// are required.
type Config struct {
	// AlphaURL and BravoURL are the API roots of the providers; with the
	// simulator, its AlphaURL() and BravoURL().
	AlphaURL string
	BravoURL string
	// The webhook secrets, the same the simulator signs with.
	AlphaWebhookSecret string
	BravoWebhookSecret string
	KafkaBrokers       []string
	// KafkaTopic defaults to psp.events.v1. The topic must exist.
	KafkaTopic string
	// APIToken defaults to Token.
	APIToken string
	// ProviderTimeout defaults to 2s, PublishTimeout to 1s (the shortest
	// the Kafka client allows).
	ProviderTimeout time.Duration
	PublishTimeout  time.Duration
	// Logger defaults to discarding everything.
	Logger *slog.Logger
}

// Gateway is a running test gateway.
type Gateway struct {
	// GRPCAddr is host:port of the gRPC API.
	GRPCAddr string
	// HTTPURL is the base of the HTTP side, such as "http://127.0.0.1:49200".
	HTTPURL string
	// WebhookURL is what the simulator needs as its webhook URL.
	WebhookURL string
	// Token is the bearer token the gRPC API accepts.
	Token string

	cancel context.CancelFunc
	done   chan error
}

// Start runs a gateway and returns once both ports are open.
func Start(cfg Config) (*Gateway, error) {
	if cfg.KafkaTopic == "" {
		cfg.KafkaTopic = kafkaout.Topic
	}
	if cfg.APIToken == "" {
		cfg.APIToken = Token
	}
	if cfg.ProviderTimeout <= 0 {
		cfg.ProviderTimeout = 2 * time.Second
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = kafkaout.MinDeliveryTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}

	ctx, cancel := context.WithCancel(context.Background())
	g := &Gateway{Token: cfg.APIToken, cancel: cancel, done: make(chan error, 1)}
	type addrs struct{ http, grpc net.Addr }
	listening := make(chan addrs, 1)
	go func() {
		g.done <- server.Run(ctx, server.Config{
			HTTPAddr:           "127.0.0.1:0",
			GRPCAddr:           "127.0.0.1:0",
			APITokens:          []string{cfg.APIToken},
			AlphaURL:           cfg.AlphaURL,
			BravoURL:           cfg.BravoURL,
			AlphaWebhookSecret: cfg.AlphaWebhookSecret,
			BravoWebhookSecret: cfg.BravoWebhookSecret,
			KafkaBrokers:       cfg.KafkaBrokers,
			KafkaTopic:         cfg.KafkaTopic,
			ProviderTimeout:    cfg.ProviderTimeout,
			PublishTimeout:     cfg.PublishTimeout,
			ShutdownTimeout:    5 * time.Second,
		}, cfg.Logger, server.Options{
			OnListening: func(httpAddr, grpcAddr net.Addr) { listening <- addrs{httpAddr, grpcAddr} },
		})
	}()

	select {
	case a := <-listening:
		g.GRPCAddr = a.grpc.String()
		g.HTTPURL = "http://" + a.http.String()
		g.WebhookURL = g.HTTPURL + "/webhooks"
		return g, nil
	case err := <-g.done:
		cancel()
		if err == nil {
			err = errors.New("gwtest: the gateway stopped before it listened")
		}
		return nil, err
	}
}

// Stop shuts the gateway down and returns what Run returned.
func (g *Gateway) Stop() error {
	g.cancel()
	return <-g.done
}
