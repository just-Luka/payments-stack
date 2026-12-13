package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/kafkaout"
	"github.com/just-Luka/payments-stack/pspgw/internal/auth"
	"github.com/just-Luka/payments-stack/pspgw/internal/server"
)

// config is everything the gateway reads from the environment.
type config struct {
	Server   server.Config
	LogLevel slog.Level
}

// Environment variables. The tokens and the two secrets have no default.
const (
	envHTTPAddr        = "PSPGW_HTTP_ADDR"
	envGRPCAddr        = "PSPGW_GRPC_ADDR"
	envAPITokens       = "PSPGW_API_TOKENS" // comma-separated, each at least 16 characters
	envAlphaURL        = "PSPGW_ALPHA_URL"
	envBravoURL        = "PSPGW_BRAVO_URL"
	envAlphaSecret     = "PSPGW_ALPHA_WEBHOOK_SECRET" // at least 16 characters
	envBravoSecret     = "PSPGW_BRAVO_WEBHOOK_SECRET" // at least 16 characters
	envKafkaBrokers    = "PSPGW_KAFKA_BROKERS"        // comma-separated
	envKafkaTopic      = "PSPGW_KAFKA_TOPIC"
	envProviderTimeout = "PSPGW_PROVIDER_TIMEOUT"
	envPublishTimeout  = "PSPGW_PUBLISH_TIMEOUT"
	envShutdownTimeout = "PSPGW_SHUTDOWN_TIMEOUT"
	envDrainDelay      = "PSPGW_DRAIN_DELAY"
	envLogLevel        = "PSPGW_LOG_LEVEL"
)

const (
	defaultHTTPAddr        = ":8081"
	defaultGRPCAddr        = ":50051"
	defaultAlphaURL        = "http://localhost:8090/alpha"
	defaultBravoURL        = "http://localhost:8090/bravo"
	defaultKafkaBrokers    = "localhost:9092"
	defaultProviderTimeout = 5 * time.Second
	defaultPublishTimeout  = 5 * time.Second
	defaultShutdownTimeout = 15 * time.Second
)

// loadConfig reads the configuration. getenv is os.Getenv outside tests.
// Error messages name the variable and never repeat its value: a value
// may be a secret.
func loadConfig(getenv func(string) string) (config, error) {
	get := func(key, fallback string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return fallback
	}
	var errs []error
	positive := func(key string, fallback time.Duration) time.Duration {
		d, err := time.ParseDuration(get(key, fallback.String()))
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration such as 5s", key))
		}
		return d
	}

	cfg := config{Server: server.Config{
		HTTPAddr:  get(envHTTPAddr, defaultHTTPAddr),
		GRPCAddr:  get(envGRPCAddr, defaultGRPCAddr),
		APITokens: splitList(getenv(envAPITokens)),
		AlphaURL:  get(envAlphaURL, defaultAlphaURL),
		BravoURL:  get(envBravoURL, defaultBravoURL),
		// Not trimmed: a secret is used byte for byte.
		AlphaWebhookSecret: getenv(envAlphaSecret),
		BravoWebhookSecret: getenv(envBravoSecret),
		KafkaBrokers:       splitList(get(envKafkaBrokers, defaultKafkaBrokers)),
		KafkaTopic:         get(envKafkaTopic, kafkaout.Topic),
		ProviderTimeout:    positive(envProviderTimeout, defaultProviderTimeout),
		ShutdownTimeout:    positive(envShutdownTimeout, defaultShutdownTimeout),
	}}

	if len(cfg.Server.APITokens) == 0 {
		errs = append(errs, fmt.Errorf("%s is required: the API refuses to run without a token", envAPITokens))
	} else if _, err := auth.NewVerifier(cfg.Server.APITokens); err != nil {
		errs = append(errs, fmt.Errorf("%s: every token must have at least %d characters", envAPITokens, auth.MinTokenLength))
	}
	for _, u := range []struct{ key, value string }{{envAlphaURL, cfg.Server.AlphaURL}, {envBravoURL, cfg.Server.BravoURL}} {
		parsed, err := url.Parse(u.value)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
			errs = append(errs, fmt.Errorf("%s must be an http or https URL without credentials", u.key))
		}
	}
	for _, s := range []struct{ key, value string }{{envAlphaSecret, cfg.Server.AlphaWebhookSecret}, {envBravoSecret, cfg.Server.BravoWebhookSecret}} {
		if len(s.value) < server.MinSecretLength {
			errs = append(errs, fmt.Errorf("%s is required, at least %d characters: webhooks are verified with it", s.key, server.MinSecretLength))
		}
	}
	if len(cfg.Server.KafkaBrokers) == 0 {
		errs = append(errs, fmt.Errorf("%s names no broker", envKafkaBrokers))
	}

	var err error
	// The Kafka client refuses a delivery timeout below one second.
	cfg.Server.PublishTimeout, err = time.ParseDuration(get(envPublishTimeout, defaultPublishTimeout.String()))
	if err != nil || cfg.Server.PublishTimeout < kafkaout.MinDeliveryTimeout {
		errs = append(errs, fmt.Errorf("%s must be a duration of at least %s, such as 5s", envPublishTimeout, kafkaout.MinDeliveryTimeout))
	}
	if cfg.Server.DrainDelay, err = time.ParseDuration(get(envDrainDelay, "0s")); err != nil || cfg.Server.DrainDelay < 0 {
		errs = append(errs, fmt.Errorf("%s must be a duration such as 5s", envDrainDelay))
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(get(envLogLevel, "info"))); err != nil {
		errs = append(errs, fmt.Errorf("%s must be debug, info, warn or error", envLogLevel))
	}

	if len(errs) > 0 {
		return config{}, errors.Join(errs...)
	}
	return cfg, nil
}

func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
