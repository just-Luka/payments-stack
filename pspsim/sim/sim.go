// Package sim runs the two fake payment providers, alpha and bravo, in one
// HTTP handler. It is a test tool: the command pspsim serves it for demos,
// and tests anywhere in this module start it in their own process with
// Start.
//
// What each provider's requests, answers and webhooks look like, and which
// instrument token prefix selects which behaviour, is described in
// docs/architecture.md.
package sim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/just-Luka/payments-stack/pspsim/internal/alpha"
	"github.com/just-Luka/payments-stack/pspsim/internal/bravo"
	"github.com/just-Luka/payments-stack/pspsim/internal/engine"
)

// The names of the fake providers. A webhook of a provider goes to the
// webhook URL plus a slash plus its name.
const (
	Alpha = alpha.Name
	Bravo = bravo.Name
)

// Instrument token prefixes. The prefix selects what a provider does with
// the payment; the rest of the token is free.
const (
	TokenOK          = string(engine.OK)          // accept, then webhook "succeeded"
	TokenDecline     = string(engine.Decline)     // decline: the payment itself is refused
	TokenUnsupported = string(engine.Unsupported) // alpha declines as not supported; bravo accepts
	TokenDown        = string(engine.Down)        // alpha answers 503 and takes nothing; bravo accepts
	TokenHang        = string(engine.Hang)        // take the request, answer late; status shows a success; no webhook
	TokenDup         = string(engine.Dup)         // accept, then the same success webhook three times
	TokenOrder       = string(engine.Order)       // accept, then "succeeded" before "pending"
	TokenLateFail    = string(engine.LateFail)    // accept, "succeeded", then "failed"
	TokenSilent      = string(engine.Silent)      // accept, succeed, no webhook; status shows the success
	TokenStuck       = string(engine.Stuck)       // accept, stay pending for ever, no webhook
	TokenAmount      = string(engine.Amount)      // accept, then "succeeded" with one minor unit more
)

// MinSecretLength is the shortest webhook secret the simulator signs with.
const MinSecretLength = 16

// Config configures a simulator. Only the secrets are required.
type Config struct {
	// WebhookURL is where webhooks go, without the provider's name: for
	// the gateway "http://host:8081/webhooks". It may be set later with
	// SetWebhookURL; until then webhooks are dropped.
	WebhookURL string
	// AlphaSecret and BravoSecret sign the webhooks of each provider.
	AlphaSecret string
	BravoSecret string

	// StepDelay is the pause before each step that follows an accepted
	// payment. Default 10ms.
	StepDelay time.Duration
	// HangDuration is how long the answer of a tok_hang_ payment is held
	// back. It must be longer than the caller's time limit. Default 2s.
	HangDuration time.Duration
	// WebhookAttempts is how often one webhook is tried while the
	// receiver does not answer 2xx. Default 8.
	WebhookAttempts int
	// WebhookBackoff is the pause after the first failed try; it doubles
	// up to WebhookBackoffMax. Defaults 20ms and 500ms.
	WebhookBackoff    time.Duration
	WebhookBackoffMax time.Duration
	// WebhookTimeout bounds one try. Default 2s.
	WebhookTimeout time.Duration

	// Now is the clock for timestamps and signatures. Default time.Now.
	Now    func() time.Time
	Logger *slog.Logger
}

// Delivery is one try to send one webhook: the provider, the provider's
// event id, the number of the try, the HTTP status of the answer (0 if
// none came), and the body and signature headers that were sent.
type Delivery = engine.Delivery

// Payment is a payment as a fake provider holds it.
type Payment = engine.Payment

// Status is the state of a payment at a provider.
type Status = engine.Status

// Payment statuses at a provider. Each provider has its own words for them.
const (
	Pending   = engine.Pending
	Succeeded = engine.Succeeded
	Failed    = engine.Failed
)

// Simulator is the two fake providers. It is safe for concurrent use.
type Simulator struct {
	eng     *engine.Engine
	handler http.Handler
}

// New returns a simulator. Call Close when done with it.
func New(cfg Config) (*Simulator, error) {
	if len(cfg.AlphaSecret) < MinSecretLength || len(cfg.BravoSecret) < MinSecretLength {
		return nil, fmt.Errorf("sim: both webhook secrets are required, each at least %d characters", MinSecretLength)
	}
	eng := engine.New(engine.Config{
		StepDelay:         cfg.StepDelay,
		HangDuration:      cfg.HangDuration,
		WebhookAttempts:   cfg.WebhookAttempts,
		WebhookBackoff:    cfg.WebhookBackoff,
		WebhookBackoffMax: cfg.WebhookBackoffMax,
		WebhookTimeout:    cfg.WebhookTimeout,
		Now:               cfg.Now,
		Logger:            cfg.Logger,
	}, cfg.WebhookURL)

	mux := http.NewServeMux()
	alpha.New(eng, cfg.AlphaSecret).Register(mux)
	bravo.New(eng, cfg.BravoSecret).Register(mux)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}` + "\n"))
	})
	return &Simulator{eng: eng, handler: mux}, nil
}

// Handler serves both providers and /healthz.
func (s *Simulator) Handler() http.Handler { return s.handler }

// SetWebhookURL changes where webhooks go. Tests need it: the gateway
// must know the simulator's address and the simulator the gateway's, and
// one of them starts first.
func (s *Simulator) SetWebhookURL(url string) { s.eng.SetWebhookURL(url) }

// Deliveries returns every webhook try so far, oldest first.
func (s *Simulator) Deliveries() []Delivery { return s.eng.Deliveries() }

// Lookup returns the payment a provider holds for an idempotency key
// (the gateway's attempt id).
func (s *Simulator) Lookup(provider, key string) (Payment, bool) {
	p, ok := s.eng.Find(provider, key)
	if !ok || p.Key != key {
		return Payment{}, false
	}
	return p, true
}

// WaitIdle returns when no scenario is playing any more: every webhook of
// every payment started so far was acknowledged or given up.
func (s *Simulator) WaitIdle(ctx context.Context) error { return s.eng.WaitIdle(ctx) }

// Close stops all scenarios, drops webhooks that were not delivered yet
// and releases held answers.
func (s *Simulator) Close() { s.eng.Close() }

// Server is a simulator that listens on a local port.
type Server struct {
	*Simulator
	// URL is the base address, such as "http://127.0.0.1:49152". Alpha
	// lives under URL + "/alpha", bravo under URL + "/bravo".
	URL string

	http *http.Server
	done chan struct{}
}

// Start runs a simulator on a free port of the loopback address. Close it
// when the test ends.
func Start(cfg Config) (*Server, error) {
	s, err := New(cfg)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("sim: listen: %w", err)
	}
	srv := &Server{
		Simulator: s,
		URL:       "http://" + listener.Addr().String(),
		http:      &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second},
		done:      make(chan struct{}),
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	go func() {
		defer close(srv.done)
		if err := srv.http.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("simulator server stopped", slog.Any("error", err))
		}
	}()
	return srv, nil
}

// AlphaURL is the base URL of alpha's API.
func (s *Server) AlphaURL() string { return s.URL + "/alpha" }

// BravoURL is the base URL of bravo's API.
func (s *Server) BravoURL() string { return s.URL + "/bravo" }

// Close stops the simulator and its listener. Held answers are dropped.
func (s *Server) Close() {
	s.Simulator.Close()
	_ = s.http.Close()
	<-s.done
}
