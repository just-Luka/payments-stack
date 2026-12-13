// Package apptest holds the stand-ins the tests of the payments core
// share: a provider gateway that answers as scripted, a clock that is set
// by hand, a store wrapper that crashes on demand, and metrics that count.
package apptest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// --- gateway -----------------------------------------------------------------

// ErrDeadlineExceeded is what the gateway returns when the provider did
// not answer in time: the outcome is unknown.
var ErrDeadlineExceeded = errors.New("deadline exceeded: the provider did not answer in time")

// InitiateStep is one scripted answer to Initiate.
type InitiateStep struct {
	Answer app.InitiateAnswer
	Err    error
}

// StatusStep is one scripted answer to GetStatus.
type StatusStep struct {
	Answer app.StatusAnswer
	Err    error
}

// The answers of the contract's table "How a gateway answer is read".

// Accepted is the answer of a provider that took the request.
func Accepted() InitiateStep {
	return InitiateStep{Answer: app.InitiateAnswer{Accepted: true}}
}

// DeclinedRetryable is a refusal by this provider; another one may take
// the payment.
func DeclinedRetryable(code string) InitiateStep {
	return InitiateStep{Answer: app.InitiateAnswer{DeclineCode: code, RetryableElsewhere: true}}
}

// DeclinedFinal is a refusal of the payment itself.
func DeclinedFinal(code string) InitiateStep {
	return InitiateStep{Answer: app.InitiateAnswer{DeclineCode: code}}
}

// Unavailable means the provider did not take the request (gRPC
// UNAVAILABLE).
func Unavailable() InitiateStep {
	return InitiateStep{Err: fmt.Errorf("gateway: %w", app.ErrProviderUnavailable)}
}

// DeadlineExceeded means the outcome is unknown (gRPC DEADLINE_EXCEEDED).
func DeadlineExceeded() InitiateStep { return InitiateStep{Err: ErrDeadlineExceeded} }

// Status answers with one of NOT_FOUND, PENDING, SUCCEEDED and FAILED.
func Status(status domain.ProviderStatus, failureCode string) StatusStep {
	return StatusStep{Answer: app.StatusAnswer{Status: status, FailureCode: failureCode}}
}

// StatusError means the status question itself got no answer.
func StatusError() StatusStep { return StatusStep{Err: ErrDeadlineExceeded} }

// Gateway is a provider gateway that answers as scripted. Without a
// script it accepts every Initiate and answers PENDING to every status
// question.
//
// Like a real provider it is idempotent on the attempt id: once it gave an
// attempt a definite answer (accepted or declined), it repeats that answer.
// InitiateFunc and StatusFunc take over completely when they are set.
type Gateway struct {
	mu sync.Mutex

	initiate map[string][]InitiateStep // per provider, used up in order
	status   map[string][]StatusStep
	answered map[string]app.InitiateAnswer // per attempt id

	initiateCalls map[string]int // per attempt id
	statusCalls   map[string]int
	requests      []app.InitiateRequest

	// InitiateFunc and StatusFunc, when set, answer every call themselves.
	InitiateFunc func(r app.InitiateRequest) (app.InitiateAnswer, error)
	StatusFunc   func(r app.StatusRequest) (app.StatusAnswer, error)
	// BeforeInitiate, when set, runs while the call is "on the wire": no
	// lock is held and no transaction is open. Tests use it to make
	// something else happen in the middle of a call.
	BeforeInitiate func(r app.InitiateRequest)
}

// NewGateway returns a gateway with no script.
func NewGateway() *Gateway {
	return &Gateway{
		initiate:      map[string][]InitiateStep{},
		status:        map[string][]StatusStep{},
		answered:      map[string]app.InitiateAnswer{},
		initiateCalls: map[string]int{},
		statusCalls:   map[string]int{},
	}
}

// ScriptInitiate queues answers for a provider's next Initiate calls.
func (g *Gateway) ScriptInitiate(provider string, steps ...InitiateStep) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.initiate[provider] = append(g.initiate[provider], steps...)
}

// ScriptStatus queues answers for a provider's next status questions.
func (g *Gateway) ScriptStatus(provider string, steps ...StatusStep) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.status[provider] = append(g.status[provider], steps...)
}

// Initiate implements app.ProviderGateway.
func (g *Gateway) Initiate(_ context.Context, r app.InitiateRequest) (app.InitiateAnswer, error) {
	if hook := g.BeforeInitiate; hook != nil {
		hook(r)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.initiateCalls[r.AttemptID]++
	g.requests = append(g.requests, r)

	if g.InitiateFunc != nil {
		return g.InitiateFunc(r)
	}
	if before, ok := g.answered[r.AttemptID]; ok {
		return before, nil
	}
	step := Accepted()
	if queue := g.initiate[r.Provider]; len(queue) > 0 {
		step, g.initiate[r.Provider] = queue[0], queue[1:]
	}
	if step.Err != nil {
		return app.InitiateAnswer{}, step.Err
	}
	if step.Answer.Accepted && step.Answer.ProviderRef == "" {
		step.Answer.ProviderRef = "ref-" + r.AttemptID
	}
	g.answered[r.AttemptID] = step.Answer
	return step.Answer, nil
}

// GetStatus implements app.ProviderGateway.
func (g *Gateway) GetStatus(_ context.Context, r app.StatusRequest) (app.StatusAnswer, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.statusCalls[r.AttemptID]++

	if g.StatusFunc != nil {
		return g.StatusFunc(r)
	}
	step := Status(domain.StatusPending, "")
	if queue := g.status[r.Provider]; len(queue) > 0 {
		step, g.status[r.Provider] = queue[0], queue[1:]
	}
	return step.Answer, step.Err
}

// InitiateCalls is how often Initiate was called for an attempt.
func (g *Gateway) InitiateCalls(attemptID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.initiateCalls[attemptID]
}

// StatusCalls is how often GetStatus was called for an attempt.
func (g *Gateway) StatusCalls(attemptID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.statusCalls[attemptID]
}

// Requests returns every Initiate request, in the order they came.
func (g *Gateway) Requests() []app.InitiateRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]app.InitiateRequest(nil), g.requests...)
}

// --- clock -------------------------------------------------------------------

// Clock is a clock that moves only when told.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock returns a clock that shows start.
func NewClock(start time.Time) *Clock { return &Clock{now: start} }

// Now implements app.Clock.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// --- identifiers -------------------------------------------------------------

// SequentialIDs makes UUIDs that count up, so that a failing test shows
// the same ids every time.
type SequentialIDs struct {
	mu sync.Mutex
	n  uint64
}

// NewID implements app.IDGenerator.
func (s *SequentialIDs) NewID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n++
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", s.n)
}

// --- a store that crashes ----------------------------------------------------

// ErrCrash is the error of a transaction that was made to fail.
var ErrCrash = errors.New("simulated crash before the commit")

// CrashingStore wraps a store. On demand a transaction does all its work
// and then rolls back, as if the process had died just before the commit.
type CrashingStore struct {
	app.PaymentStore
	mu      sync.Mutex
	crashIn int // 1: the next transaction crashes; 0: none
}

// CrashTransaction makes the n-th transaction from now roll back (1 is the
// next one).
func (c *CrashingStore) CrashTransaction(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.crashIn = n
}

// InTx implements app.PaymentStore.
func (c *CrashingStore) InTx(ctx context.Context, fn func(tx app.Tx) error) error {
	c.mu.Lock()
	crash := c.crashIn == 1
	if c.crashIn > 0 {
		c.crashIn--
	}
	c.mu.Unlock()
	if !crash {
		return c.PaymentStore.InTx(ctx, fn)
	}
	return c.PaymentStore.InTx(ctx, func(tx app.Tx) error {
		if err := fn(tx); err != nil {
			return err
		}
		return ErrCrash
	})
}

// --- metrics -----------------------------------------------------------------

// Metrics counts what the service reports.
type Metrics struct {
	mu        sync.Mutex
	counts    map[string]int
	Imbalance map[string]int64
	Pending   int64
	Review    int64
}

// NewMetrics returns empty counters.
func NewMetrics() *Metrics {
	return &Metrics{counts: map[string]int{}, Imbalance: map[string]int64{}}
}

// Count returns a counter by its name and label values, for example
// Count("payment", "DEPOSIT", "COMPLETED").
func (m *Metrics) Count(parts ...string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counts[fmt.Sprint(parts)]
}

func (m *Metrics) add(parts ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counts[fmt.Sprint(parts)]++
}

// PaymentState implements app.Metrics.
func (m *Metrics) PaymentState(d domain.Direction, s domain.PaymentState) {
	m.add("payment", string(d), string(s))
}

// AttemptOutcome implements app.Metrics.
func (m *Metrics) AttemptOutcome(provider, outcome string) { m.add("attempt", provider, outcome) }

// SagaStep implements app.Metrics.
func (m *Metrics) SagaStep(step string, _ time.Duration) { m.add("step", step) }

// ProviderEvent implements app.Metrics.
func (m *Metrics) ProviderEvent(result string) { m.add("event", result) }

// OutboxBacklog implements app.Metrics.
func (m *Metrics) OutboxBacklog(pending int64, _ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Pending = pending
}

// NeedsReview implements app.Metrics.
func (m *Metrics) NeedsReview(count int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Review = count
}

// LedgerImbalance implements app.Metrics.
func (m *Metrics) LedgerImbalance(currency string, sumMinor int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Imbalance[currency] = sumMinor
}
