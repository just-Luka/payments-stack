package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/just-Luka/payments-stack/pspsim/sim"
)

// config is everything the simulator reads from the environment.
type config struct {
	Addr string
	Sim  sim.Config
	// LogLevel is the lowest level that is written.
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
}

// Environment variables. Only the two secrets have no default.
const (
	envAddr              = "PSPSIM_ADDR"
	envWebhookURL        = "PSPSIM_WEBHOOK_URL"          // without the provider's name
	envAlphaSecret       = "PSPSIM_ALPHA_WEBHOOK_SECRET" // at least 16 characters
	envBravoSecret       = "PSPSIM_BRAVO_WEBHOOK_SECRET" // at least 16 characters
	envStepDelay         = "PSPSIM_STEP_DELAY"
	envHangDuration      = "PSPSIM_HANG_DURATION"
	envWebhookAttempts   = "PSPSIM_WEBHOOK_ATTEMPTS"
	envWebhookBackoff    = "PSPSIM_WEBHOOK_BACKOFF"
	envWebhookBackoffMax = "PSPSIM_WEBHOOK_BACKOFF_MAX"
	envWebhookTimeout    = "PSPSIM_WEBHOOK_TIMEOUT"
	envLogLevel          = "PSPSIM_LOG_LEVEL"
	envShutdownTimeout   = "PSPSIM_SHUTDOWN_TIMEOUT"
)

// Defaults of the binary. They are slower than the library's, so that a
// person can watch a demo, and the hang outlasts the gateway's time limit
// of five seconds.
const (
	defaultAddr              = ":8090"
	defaultWebhookURL        = "http://localhost:8081/webhooks"
	defaultStepDelay         = 200 * time.Millisecond
	defaultHangDuration      = 30 * time.Second
	defaultWebhookAttempts   = 10
	defaultWebhookBackoff    = 200 * time.Millisecond
	defaultWebhookBackoffMax = 5 * time.Second
	defaultWebhookTimeout    = 5 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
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
	duration := func(key string, fallback time.Duration) time.Duration {
		d, err := time.ParseDuration(get(key, fallback.String()))
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration such as 200ms", key))
		}
		return d
	}

	cfg := config{
		Addr: get(envAddr, defaultAddr),
		Sim: sim.Config{
			WebhookURL:        get(envWebhookURL, defaultWebhookURL),
			AlphaSecret:       getenv(envAlphaSecret),
			BravoSecret:       getenv(envBravoSecret),
			StepDelay:         duration(envStepDelay, defaultStepDelay),
			HangDuration:      duration(envHangDuration, defaultHangDuration),
			WebhookBackoff:    duration(envWebhookBackoff, defaultWebhookBackoff),
			WebhookBackoffMax: duration(envWebhookBackoffMax, defaultWebhookBackoffMax),
			WebhookTimeout:    duration(envWebhookTimeout, defaultWebhookTimeout),
		},
		ShutdownTimeout: duration(envShutdownTimeout, defaultShutdownTimeout),
	}

	for _, secret := range []struct{ key, value string }{{envAlphaSecret, cfg.Sim.AlphaSecret}, {envBravoSecret, cfg.Sim.BravoSecret}} {
		if len(secret.value) < sim.MinSecretLength {
			errs = append(errs, fmt.Errorf("%s is required, at least %d characters: webhooks are signed with it", secret.key, sim.MinSecretLength))
		}
	}
	if u, err := url.Parse(cfg.Sim.WebhookURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		errs = append(errs, fmt.Errorf("%s must be an http or https URL", envWebhookURL))
	}
	var err error
	if cfg.Sim.WebhookAttempts, err = strconv.Atoi(get(envWebhookAttempts, strconv.Itoa(defaultWebhookAttempts))); err != nil || cfg.Sim.WebhookAttempts < 1 {
		errs = append(errs, fmt.Errorf("%s must be a whole number of at least 1", envWebhookAttempts))
	}
	if cfg.Sim.WebhookBackoffMax < cfg.Sim.WebhookBackoff {
		errs = append(errs, fmt.Errorf("%s must not be shorter than %s", envWebhookBackoffMax, envWebhookBackoff))
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(get(envLogLevel, "info"))); err != nil {
		errs = append(errs, fmt.Errorf("%s must be debug, info, warn or error", envLogLevel))
	}

	if len(errs) > 0 {
		return config{}, errors.Join(errs...)
	}
	return cfg, nil
}
