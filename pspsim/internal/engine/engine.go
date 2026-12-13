// Package engine is the part of the simulator that both fake providers
// share: the payments in memory, the scenarios, and the delivery of
// webhooks with retries. It knows nothing about a provider's request
// shapes or signatures; those are a Dialect.
package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Status of a payment at a fake provider.
type Status string

// The three states a provider reports. Each dialect has its own words.
const (
	Pending   Status = "pending"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
)

// Reason says why a payment failed. Each dialect has its own codes.
type Reason string

// The reasons the scenarios produce.
const (
	InsufficientFunds Reason = "insufficient_funds"
	NotSupported      Reason = "not_supported"
	InvalidInstrument Reason = "invalid_instrument"
	ProcessingError   Reason = "processing_error"
)

// Kind is the direction of the money.
type Kind string

// A payin is a deposit, a payout a withdrawal.
const (
	Payin  Kind = "payin"
	Payout Kind = "payout"
)

// Request is a start request after a dialect has read it.
type Request struct {
	// Key is the idempotency key the caller sent.
	Key         string
	Kind        Kind
	AmountMinor int64
	Currency    string // upper case
	Method      string
	Token       string
	// PaymentID is the caller's own reference. The provider only echoes it.
	PaymentID string
}

// Payment is one payment at one fake provider.
type Payment struct {
	Request
	// Ref is the provider's own id.
	Ref       string
	Status    Status
	Reason    Reason
	CreatedAt time.Time
	// Hang tells the dialect to hold its answer back (scenario tok_hang_).
	Hang bool
}

// Event is one webhook. A redelivery is the same Event with the same ID.
type Event struct {
	ID          string
	Payment     Payment
	Status      Status
	Reason      Reason
	AmountMinor int64
	At          time.Time
}

// Result of Start.
type Result int

// What Start did with a request.
const (
	// Created: a new payment was stored.
	Created Result = iota
	// Replayed: the key was known; the stored payment is returned.
	Replayed
	// Conflict: the key was known with other data.
	Conflict
	// Unavailable: the provider plays dead; nothing was stored.
	Unavailable
)

// Dialect is what differs between the fake providers.
type Dialect interface {
	Name() string
	// Adjust turns a scenario into what this provider does with it. The
	// providers differ on purpose, so that a fallback has somewhere to go.
	Adjust(s Scenario) Scenario
	// NewRef makes the provider's id for a new payment.
	NewRef(k Kind) string
	// NewEventID makes the provider's id for a new webhook.
	NewEventID() string
	// Encode returns the webhook body of an event.
	Encode(e Event) ([]byte, error)
	// Sign returns the signature headers for a body sent at now.
	Sign(body []byte, now time.Time) http.Header
}

// Delivery is one try to send one webhook.
type Delivery struct {
	Provider string
	EventID  string
	// Try counts from 1 per send of an event. A scenario that sends the
	// same event three times starts three times at 1.
	Try int
	// EventStatus is the payment status the webhook reports.
	EventStatus Status
	// HTTPStatus is 0 when no answer came.
	HTTPStatus int
	Err        string
	Body       []byte
	Header     http.Header
}

// Config sets the timing. Zero values get small defaults, so tests are fast.
type Config struct {
	// StepDelay is the pause before each step of a scenario after the
	// payment was accepted.
	StepDelay time.Duration
	// HangDuration is how long the answer of a tok_hang_ payment is held back.
	HangDuration time.Duration
	// WebhookAttempts is how often one webhook is tried before it is dropped.
	WebhookAttempts int
	// WebhookBackoff is the pause after the first failed try. It doubles
	// up to WebhookBackoffMax.
	WebhookBackoff    time.Duration
	WebhookBackoffMax time.Duration
	// WebhookTimeout bounds one try.
	WebhookTimeout time.Duration
	Now            func() time.Time
	Logger         *slog.Logger
}

// Defaults for a Config. They suit tests; the binary sets slower ones.
const (
	DefaultStepDelay         = 10 * time.Millisecond
	DefaultHangDuration      = 2 * time.Second
	DefaultWebhookAttempts   = 8
	DefaultWebhookBackoff    = 20 * time.Millisecond
	DefaultWebhookBackoffMax = 500 * time.Millisecond
	DefaultWebhookTimeout    = 2 * time.Second

	// maxDeliveries bounds the delivery log of a long-running simulator.
	maxDeliveries = 10000
	// maxAnswerBytes is how much of a webhook answer is read.
	maxAnswerBytes = 4 << 10
)

// Engine holds the state of the simulator. It is safe for concurrent use.
type Engine struct {
	cfg    Config
	client *http.Client

	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	webhookURL string
	byKey      map[string]*Payment // provider NUL key
	byRef      map[string]*Payment // provider NUL ref
	deliveries []Delivery
	running    int
	idle       chan struct{} // closed while nothing is running
	closed     bool
}

// New returns an engine. webhookURL may be empty and set later.
func New(cfg Config, webhookURL string) *Engine {
	if cfg.StepDelay <= 0 {
		cfg.StepDelay = DefaultStepDelay
	}
	if cfg.HangDuration <= 0 {
		cfg.HangDuration = DefaultHangDuration
	}
	if cfg.WebhookAttempts <= 0 {
		cfg.WebhookAttempts = DefaultWebhookAttempts
	}
	if cfg.WebhookBackoff <= 0 {
		cfg.WebhookBackoff = DefaultWebhookBackoff
	}
	if cfg.WebhookBackoffMax < cfg.WebhookBackoff {
		cfg.WebhookBackoffMax = max(DefaultWebhookBackoffMax, cfg.WebhookBackoff)
	}
	if cfg.WebhookTimeout <= 0 {
		cfg.WebhookTimeout = DefaultWebhookTimeout
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	ctx, cancel := context.WithCancel(context.Background())
	idle := make(chan struct{})
	close(idle)
	return &Engine{
		cfg: cfg,
		client: &http.Client{
			Timeout: cfg.WebhookTimeout,
			// A redirect is not an acknowledgement.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		ctx:        ctx,
		cancel:     cancel,
		webhookURL: strings.TrimRight(webhookURL, "/"),
		byKey:      make(map[string]*Payment),
		byRef:      make(map[string]*Payment),
		idle:       idle,
	}
}

// SetWebhookURL changes where webhooks go. The provider's name is added
// as the last path element.
func (e *Engine) SetWebhookURL(url string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.webhookURL = strings.TrimRight(url, "/")
}

// Start stores a new payment and plays its scenario, or returns what the
// same idempotency key started before.
func (e *Engine) Start(d Dialect, req Request) (Payment, Result) {
	scenario := d.Adjust(ScenarioOf(req.Token))

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return Payment{}, Unavailable
	}
	if scenario == Down {
		// Before the lookup: a provider that is down knows no keys.
		e.mu.Unlock()
		return Payment{}, Unavailable
	}
	id := d.Name() + "\x00" + req.Key
	if known, ok := e.byKey[id]; ok {
		defer e.mu.Unlock()
		if known.Request != req {
			return Payment{}, Conflict
		}
		return *known, Replayed
	}

	p := &Payment{Request: req, Ref: d.NewRef(req.Kind), Status: Pending, CreatedAt: e.cfg.Now()}
	switch scenario {
	case Decline:
		p.Status, p.Reason = Failed, InsufficientFunds
	case Unsupported:
		p.Status, p.Reason = Failed, NotSupported
	case Invalid:
		p.Status, p.Reason = Failed, InvalidInstrument
	case Hang:
		// The payment is done before the answer is held back, so a status
		// query that races the hanging call already sees the success.
		p.Status, p.Hang = Succeeded, true
	}
	e.byKey[id] = p
	e.byRef[d.Name()+"\x00"+p.Ref] = p
	created := *p

	plays := false
	switch scenario {
	case OK, Dup, Order, LateFail, Silent, Amount:
		plays = true
		e.running++
		if e.running == 1 {
			e.idle = make(chan struct{})
		}
	}
	e.mu.Unlock()

	if plays {
		go e.play(d, id, scenario, created)
	}
	return created, Created
}

// Find returns a payment by its idempotency key or by the provider's id.
func (e *Engine) Find(provider, id string) (Payment, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if p, ok := e.byKey[provider+"\x00"+id]; ok {
		return *p, true
	}
	if p, ok := e.byRef[provider+"\x00"+id]; ok {
		return *p, true
	}
	return Payment{}, false
}

// Hold blocks for the hang duration. It returns false if the caller went
// away or the engine was closed first; there is then nobody to answer.
func (e *Engine) Hold(ctx context.Context) bool {
	timer := time.NewTimer(e.cfg.HangDuration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	case <-e.ctx.Done():
		return false
	}
}

// Deliveries returns a copy of the delivery log, oldest first.
func (e *Engine) Deliveries() []Delivery {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]Delivery(nil), e.deliveries...)
}

// WaitIdle returns when no scenario is playing: every webhook was
// acknowledged or given up.
func (e *Engine) WaitIdle(ctx context.Context) error {
	for {
		e.mu.Lock()
		idle := e.idle
		e.mu.Unlock()
		select {
		case <-idle:
			// A scenario may have started between the two looks.
			e.mu.Lock()
			still := e.running == 0
			e.mu.Unlock()
			if still {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close stops every scenario and releases every held answer. It returns
// when no goroutine of the engine is left.
func (e *Engine) Close() {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.cancel()
	_ = e.WaitIdle(context.Background())
	e.client.CloseIdleConnections()
}

// play runs the steps that follow an accepted payment.
func (e *Engine) play(d Dialect, id string, scenario Scenario, p Payment) {
	defer e.done()

	// Made at accept time, sent late: scenario tok_order_.
	pending := e.event(d, p, Pending, "", p.AmountMinor, p.CreatedAt)

	if !e.sleep(e.cfg.StepDelay) {
		return
	}
	p = e.set(id, Succeeded, "")
	amount := p.AmountMinor
	if scenario == Amount {
		amount++ // "another amount": one minor unit more
	}
	succeeded := e.event(d, p, Succeeded, "", amount, e.cfg.Now())

	switch scenario {
	case Silent:
	case OK, Amount:
		e.deliver(d, succeeded)
	case Dup:
		for range 3 {
			e.deliver(d, succeeded)
		}
	case Order:
		e.deliver(d, succeeded)
		e.deliver(d, pending)
	case LateFail:
		e.deliver(d, succeeded)
		if !e.sleep(e.cfg.StepDelay) {
			return
		}
		p = e.set(id, Failed, ProcessingError)
		e.deliver(d, e.event(d, p, Failed, ProcessingError, p.AmountMinor, e.cfg.Now()))
	}
}

func (e *Engine) done() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.running--
	if e.running == 0 {
		close(e.idle)
	}
}

func (e *Engine) set(id string, s Status, r Reason) Payment {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.byKey[id]
	p.Status, p.Reason = s, r
	return *p
}

func (e *Engine) event(d Dialect, p Payment, s Status, r Reason, amount int64, at time.Time) Event {
	p.Status, p.Reason = s, r
	return Event{ID: d.NewEventID(), Payment: p, Status: s, Reason: r, AmountMinor: amount, At: at}
}

// sleep returns false if the engine was closed meanwhile.
func (e *Engine) sleep(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-e.ctx.Done():
		return false
	}
}

// deliver sends one webhook until the receiver acknowledges it with a 2xx
// or the tries are used up. The body is the same on every try; the
// signature is made anew, as its timestamp is the time of sending.
func (e *Engine) deliver(d Dialect, ev Event) {
	log := e.cfg.Logger.With(slog.String("provider", d.Name()), slog.String("event_id", ev.ID))
	body, err := d.Encode(ev)
	if err != nil {
		log.Error("webhook not encoded", slog.Any("error", err))
		return
	}
	backoff := e.cfg.WebhookBackoff
	for try := 1; try <= e.cfg.WebhookAttempts; try++ {
		if e.ctx.Err() != nil {
			return
		}
		e.mu.Lock()
		url := e.webhookURL
		e.mu.Unlock()
		if url == "" {
			log.Warn("webhook dropped: no webhook URL is set")
			return
		}

		header := d.Sign(body, e.cfg.Now())
		status, err := e.post(url+"/"+d.Name(), header, body)
		entry := Delivery{
			Provider: d.Name(), EventID: ev.ID, Try: try, EventStatus: ev.Status,
			HTTPStatus: status, Body: body, Header: header,
		}
		if err != nil {
			entry.Err = err.Error()
		}
		e.record(entry)

		if err == nil && status >= 200 && status < 300 {
			log.Info("webhook delivered", slog.Int("try", try), slog.String("status", string(ev.Status)))
			return
		}
		log.Warn("webhook not acknowledged", slog.Int("try", try), slog.Int("http_status", status), slog.Any("error", err))
		if try == e.cfg.WebhookAttempts || !e.sleep(backoff) {
			break
		}
		backoff = min(backoff*2, e.cfg.WebhookBackoffMax)
	}
	log.Error("webhook given up", slog.Int("tries", e.cfg.WebhookAttempts))
}

func (e *Engine) post(url string, header http.Header, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(e.ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	for name, values := range header {
		req.Header[name] = values
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "pspsim")
	resp, err := e.client.Do(req)
	if err != nil {
		// Without the URL: it is the same on every line of the log.
		if inner := errors.Unwrap(err); inner != nil {
			err = inner
		}
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxAnswerBytes))
	return resp.StatusCode, nil
}

func (e *Engine) record(d Delivery) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.deliveries) >= maxDeliveries {
		e.deliveries = append(e.deliveries[:0], e.deliveries[len(e.deliveries)/2:]...)
	}
	e.deliveries = append(e.deliveries, d)
}
