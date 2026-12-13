package main

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/adapters/kafkain"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/kafkaout"
	"github.com/just-Luka/payments-stack/payd/internal/server"
)

// config is everything the service reads from the environment.
type config struct {
	Server   server.Config
	LogLevel slog.Level
}

// Environment variables. The tokens and the database URL have no default.
const (
	envHTTPAddr            = "PAYD_HTTP_ADDR"
	envAPITokens           = "PAYD_API_TOKENS" // comma-separated, each at least 16 characters
	envDatabaseURL         = "PAYD_DATABASE_URL"
	envKafkaBrokers        = "PAYD_KAFKA_BROKERS" // comma-separated
	envProviderEventsTopic = "PAYD_PROVIDER_EVENTS_TOPIC"
	envProviderEventsDLT   = "PAYD_PROVIDER_EVENTS_DLT"
	envPaymentEventsTopic  = "PAYD_PAYMENT_EVENTS_TOPIC"
	envConsumerGroup       = "PAYD_CONSUMER_GROUP"
	envGatewayAddr         = "PAYD_GATEWAY_ADDR"
	envGatewayToken        = "PAYD_GATEWAY_TOKEN"
	envStatusAfter         = "PAYD_STATUS_AFTER"
	envPaymentDeadline     = "PAYD_PAYMENT_DEADLINE"
	envNotFoundAfter       = "PAYD_NOT_FOUND_AFTER"
	envWorkers             = "PAYD_WORKERS"
	envClaimTTL            = "PAYD_CLAIM_TTL"
	envCallTimeout         = "PAYD_CALL_TIMEOUT"
	envShutdownTimeout     = "PAYD_SHUTDOWN_TIMEOUT"
	envPollInterval        = "PAYD_POLL_INTERVAL"
	envPublishTimeout      = "PAYD_PUBLISH_TIMEOUT"
	envDrainDelay          = "PAYD_DRAIN_DELAY"
	envLogLevel            = "PAYD_LOG_LEVEL"
)

// envNames says which variable sets which field, so that the rules of
// server.Config report a fault under the name of the variable.
var envNames = map[string]string{
	"HTTPAddr":            envHTTPAddr,
	"APITokens":           envAPITokens,
	"DatabaseURL":         envDatabaseURL,
	"KafkaBrokers":        envKafkaBrokers,
	"ProviderEventsTopic": envProviderEventsTopic,
	"ProviderEventsDLT":   envProviderEventsDLT,
	"PaymentEventsTopic":  envPaymentEventsTopic,
	"ConsumerGroup":       envConsumerGroup,
	"GatewayAddr":         envGatewayAddr,
	"GatewayToken":        envGatewayToken,
	"StatusAfter":         envStatusAfter,
	"PaymentDeadline":     envPaymentDeadline,
	"NotFoundAfter":       envNotFoundAfter,
	"Workers":             envWorkers,
	"ClaimTTL":            envClaimTTL,
	"CallTimeout":         envCallTimeout,
	"ShutdownTimeout":     envShutdownTimeout,
	"PollInterval":        envPollInterval,
	"PublishTimeout":      envPublishTimeout,
	"DrainDelay":          envDrainDelay,
}

// loadConfig reads the configuration. getenv is os.Getenv outside tests.
// Every fault is reported, not just the first. Error messages name the
// variable and never repeat its value: a value may be a secret.
func loadConfig(getenv func(string) string) (config, error) {
	get := func(key, fallback string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return fallback
	}
	var errs []error
	// A value that cannot be read is reported here and replaced by its
	// default, so that the rules below do not report it a second time.
	duration := func(key string, fallback time.Duration) time.Duration {
		d, err := time.ParseDuration(get(key, fallback.String()))
		if err != nil {
			errs = append(errs, fmt.Errorf("%s must be a duration such as 5s", key))
			return fallback
		}
		return d
	}

	cfg := config{Server: server.Config{
		HTTPAddr:  get(envHTTPAddr, server.DefaultHTTPAddr),
		APITokens: splitList(getenv(envAPITokens)),
		// Not trimmed: the URL and the token are used byte for byte.
		DatabaseURL:         getenv(envDatabaseURL),
		KafkaBrokers:        splitList(get(envKafkaBrokers, server.DefaultKafkaBrokers)),
		ProviderEventsTopic: get(envProviderEventsTopic, kafkain.Topic),
		ProviderEventsDLT:   get(envProviderEventsDLT, kafkain.DeadLetterTopic),
		PaymentEventsTopic:  get(envPaymentEventsTopic, kafkaout.Topic),
		ConsumerGroup:       get(envConsumerGroup, kafkain.Group),
		GatewayAddr:         get(envGatewayAddr, server.DefaultGatewayAddr),
		GatewayToken:        getenv(envGatewayToken),
		StatusAfter:         duration(envStatusAfter, server.DefaultStatusAfter),
		PaymentDeadline:     duration(envPaymentDeadline, server.DefaultPaymentDeadline),
		NotFoundAfter:       duration(envNotFoundAfter, server.DefaultNotFoundAfter),
		ClaimTTL:            duration(envClaimTTL, server.DefaultClaimTTL),
		CallTimeout:         duration(envCallTimeout, server.DefaultCallTimeout),
		ShutdownTimeout:     duration(envShutdownTimeout, server.DefaultShutdownTimeout),
		PollInterval:        duration(envPollInterval, server.DefaultPollInterval),
		PublishTimeout:      duration(envPublishTimeout, server.DefaultPublishTimeout),
		DrainDelay:          duration(envDrainDelay, 0),
	}}

	workers, err := strconv.Atoi(get(envWorkers, strconv.Itoa(server.DefaultWorkers)))
	if err != nil {
		errs = append(errs, fmt.Errorf("%s must be a number from 1 to %d", envWorkers, server.MaxWorkers))
		workers = server.DefaultWorkers
	}
	cfg.Server.Workers = workers

	// A zero in server.Config means "the default". Given explicitly it is
	// a mistake, and must not turn into the default without a word.
	for _, d := range []struct {
		key   string
		value *time.Duration
	}{
		{envStatusAfter, &cfg.Server.StatusAfter}, {envPaymentDeadline, &cfg.Server.PaymentDeadline},
		{envNotFoundAfter, &cfg.Server.NotFoundAfter},
		{envClaimTTL, &cfg.Server.ClaimTTL}, {envCallTimeout, &cfg.Server.CallTimeout},
		{envShutdownTimeout, &cfg.Server.ShutdownTimeout}, {envPollInterval, &cfg.Server.PollInterval},
		{envPublishTimeout, &cfg.Server.PublishTimeout},
	} {
		if *d.value == 0 {
			*d.value = -1
		}
	}
	if cfg.Server.Workers == 0 {
		cfg.Server.Workers = -1
	}
	if len(cfg.Server.KafkaBrokers) == 0 {
		errs = append(errs, fmt.Errorf("%s names no broker", envKafkaBrokers))
		cfg.Server.KafkaBrokers = []string{server.DefaultKafkaBrokers}
	}

	if err := cfg.Server.ValidateAs(envNames); err != nil {
		errs = append(errs, err)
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
