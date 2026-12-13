// Package webhook is the gateway's HTTP side: POST /webhooks/{provider}
// for the providers, plus the health, readiness and metrics endpoints.
package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/metrics"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
)

// maxBodyBytes is far more than a webhook needs (under 1 KiB).
const maxBodyBytes = 64 << 10

// readinessTimeout bounds one readiness check.
const readinessTimeout = 2 * time.Second

// Publisher sends one record and returns nil only after the broker
// acknowledged it.
type Publisher interface {
	Publish(ctx context.Context, key, value []byte) error
}

// Metrics is what the adapter reports.
type Metrics interface {
	Webhook(provider, result string)
}

// Check is one dependency that must answer before the gateway is ready.
type Check struct {
	Name string
	Ping func(ctx context.Context) error
}

// Config is what the adapter needs. Providers, Publisher and
// PublishTimeout are required.
type Config struct {
	// Providers by name. The name is the last element of the webhook path.
	Providers map[string]provider.Provider
	Publisher Publisher
	// PublishTimeout bounds the wait for the broker's acknowledgement.
	PublishTimeout time.Duration
	Metrics        Metrics
	// MetricsHandler serves /metrics. Optional.
	MetricsHandler http.Handler
	Checks         []Check
	// Now is the gateway's clock. Default time.Now.
	Now    func() time.Time
	Logger *slog.Logger
}

// API holds the routes.
type API struct {
	cfg      Config
	mux      *http.ServeMux
	draining atomic.Bool
}

// New builds the routes.
func New(cfg Config) (*API, error) {
	if len(cfg.Providers) == 0 || cfg.Publisher == nil {
		return nil, errors.New("webhook: providers and publisher are required")
	}
	if cfg.PublishTimeout <= 0 {
		return nil, errors.New("webhook: the publish timeout must be positive")
	}
	if cfg.Metrics == nil {
		cfg.Metrics = noMetrics{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	a := &API{cfg: cfg, mux: http.NewServeMux()}
	a.mux.HandleFunc("POST /webhooks/{provider}", a.receive)
	a.mux.HandleFunc("GET /healthz", a.healthz)
	a.mux.HandleFunc("GET /readyz", a.readyz)
	if cfg.MetricsHandler != nil {
		a.mux.Handle("GET /metrics", cfg.MetricsHandler)
	}
	return a, nil
}

type noMetrics struct{}

func (noMetrics) Webhook(string, string) {}

// Handler returns the HTTP handler.
func (a *API) Handler() http.Handler { return a.mux }

// StartDraining makes /readyz answer 503, so that a load balancer stops
// sending traffic before the server stops. Webhooks that still arrive are
// served.
func (a *API) StartDraining() { a.draining.Store(true) }

// receive handles one webhook. The order is the point:
//
//  1. Signature and timestamp. Before they pass, the sender is nobody,
//     and learns nothing about the body.
//  2. Read and check the body.
//  3. Publish, and wait for the broker.
//
// The answer is 200 only after step 3. Any other answer makes the provider
// send the webhook again, which is harmless: the event id is the same.
func (a *API) receive(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("provider")
	p, ok := a.cfg.Providers[name]
	if !ok {
		// Not counted: the label would be whatever the sender typed.
		answer(w, http.StatusNotFound, "unknown_provider")
		return
	}
	log := a.cfg.Logger.With(slog.String("provider", name))
	receivedAt := a.cfg.Now()

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		// The signature covers the whole body, so a body that cannot be
		// read to its end cannot be verified either. It is counted with
		// the bad signatures and logged as quietly: anyone can send
		// these, in any number.
		a.cfg.Metrics.Webhook(name, metrics.WebhookBadSignature)
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			log.DebugContext(r.Context(), "webhook refused: the body is too long")
			answer(w, http.StatusRequestEntityTooLarge, "body_too_large")
			return
		}
		log.DebugContext(r.Context(), "webhook refused: the body could not be read", slog.Any("error", err))
		answer(w, http.StatusBadRequest, "invalid")
		return
	}

	event, err := p.ParseWebhook(r.Header, body, receivedAt)
	if err == nil {
		err = event.Validate(name)
	}
	switch {
	case errors.Is(err, provider.ErrBadSignature):
		a.cfg.Metrics.Webhook(name, metrics.WebhookBadSignature)
		// Anyone can send these, in any number. They must not be able to
		// fill the log. The answer does not say what was wrong.
		log.DebugContext(r.Context(), "webhook refused: bad signature", slog.Any("error", err))
		answer(w, http.StatusUnauthorized, "bad_signature")
		return
	case err != nil:
		a.cfg.Metrics.Webhook(name, metrics.WebhookInvalid)
		// Signed by the provider and still not understood: someone
		// should look at this.
		log.WarnContext(r.Context(), "webhook refused: signed, but not understood", slog.Any("error", err))
		answer(w, http.StatusBadRequest, "invalid")
		return
	}

	eventID := EventID(name, event.ID)
	log = log.With(
		slog.String("event_id", eventID),
		slog.String("attempt_id", event.AttemptID),
		slog.String("payment_id", event.PaymentID),
		slog.String("status", event.Status.String()),
	)
	key, value, err := Encode(name, event, receivedAt)
	if err != nil {
		a.cfg.Metrics.Webhook(name, metrics.WebhookInvalid)
		log.ErrorContext(r.Context(), "webhook refused: the event could not be encoded", slog.Any("error", err))
		answer(w, http.StatusBadRequest, "invalid")
		return
	}

	// The wait ends with the timeout, not with the sender's patience: a
	// sender that hangs up early must not turn a published event into one
	// that is counted as failed.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), a.cfg.PublishTimeout)
	defer cancel()
	if err := a.cfg.Publisher.Publish(ctx, key, value); err != nil {
		a.cfg.Metrics.Webhook(name, metrics.WebhookPublishFailed)
		log.ErrorContext(ctx, "webhook not published; the provider will send it again", slog.Any("error", err))
		w.Header().Set("Retry-After", "1")
		answer(w, http.StatusServiceUnavailable, "publish_failed")
		return
	}
	a.cfg.Metrics.Webhook(name, metrics.WebhookPublished)
	log.InfoContext(ctx, "webhook published")
	answer(w, http.StatusOK, "published")
}

func (a *API) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) readyz(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "draining"})
		return
	}
	failed := []string{}
	for _, check := range a.cfg.Checks {
		ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
		err := check.Ping(ctx)
		cancel()
		if err != nil {
			failed = append(failed, check.Name)
			// The cause stays in the log; it may name hosts.
			a.cfg.Logger.WarnContext(r.Context(), "readiness check failed", slog.String("check", check.Name), slog.Any("error", err))
		}
	}
	if len(failed) > 0 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "failed": failed})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

// answer writes the result of a webhook. The body is for a person who
// reads the provider's delivery log; providers act on the status alone.
func answer(w http.ResponseWriter, status int, result string) {
	writeJSON(w, status, map[string]string{"result": result})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
