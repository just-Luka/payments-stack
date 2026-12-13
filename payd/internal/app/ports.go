// Package app holds the use cases of the payments core and the ports they
// need. Adapters implement the ports; this package knows nothing about
// PostgreSQL, Kafka, gRPC or HTTP.
package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// Errors the use cases and the ports tell apart.
var (
	// ErrNotFound: no such payment or account.
	ErrNotFound = errors.New("not found")
	// ErrIdempotencyConflict: the Idempotency-Key was used before, for a
	// request with other data.
	ErrIdempotencyConflict = errors.New("the idempotency key was used for a different request")
	// ErrInsufficientFunds: a withdrawal the available balance does not
	// cover. Nothing was stored.
	ErrInsufficientFunds = errors.New("insufficient available funds")
	// ErrNoRoute: no provider is configured for the method and currency.
	// Nothing was stored.
	ErrNoRoute = errors.New("no route for this method and currency")
	// ErrUnavailable: the database cannot be reached, or it gave up on a
	// transaction for a reason that passes. Trying again is right.
	ErrUnavailable = errors.New("the database is unavailable")
	// ErrClaimLost: the worker's claim on a payment is no longer its own.
	// What it wanted to store is dropped; the new owner carries on.
	ErrClaimLost = errors.New("the claim on the payment was lost")
	// ErrClaimExpiring: the worker was so slow that too little of its
	// claim is left for a call. It made no call and stored nothing; the
	// claim runs out and the next owner carries on.
	ErrClaimExpiring = errors.New("too little of the claim on the payment is left for a call")
	// ErrProviderUnavailable: the provider did not take the request. A
	// ProviderGateway returns it (wrapped or not) for the gRPC status
	// UNAVAILABLE and for nothing else. Every other error means that the
	// outcome is unknown.
	ErrProviderUnavailable = errors.New("the provider did not take the request")
)

// Ledger is the ledger port. The interface lives with the ledger package.
type Ledger = ledger.Ledger

// PaymentStore keeps payments. Everything that changes one happens inside
// InTx.
type PaymentStore interface {
	// InTx runs fn in one database transaction: all of it is stored, or
	// none. fn may run more than once, so it must not keep what an
	// earlier run left behind.
	InTx(ctx context.Context, fn func(tx Tx) error) error

	// Payment reads a payment with its attempts and its history.
	// It returns ErrNotFound if there is none.
	Payment(ctx context.Context, id string) (PaymentDetails, error)

	// Ledger is the read side of the ledger, outside any transaction.
	Ledger() ledger.Reader

	// NeedsReview counts the payments that wait for a person.
	NeedsReview(ctx context.Context) (int64, error)

	// Ping reports whether the database answers.
	Ping(ctx context.Context) error
}

// Tx is one open database transaction.
type Tx interface {
	// Now is the database clock at the start of the transaction. Every
	// time the service stores or compares comes from here.
	Now() time.Time

	// Ledger moves money in this transaction.
	Ledger() Ledger

	// InsertPayment stores a new payment under its idempotency key. It
	// reports false, and stores nothing, if the key is taken; it waits
	// for a transaction that is about to take it.
	InsertPayment(ctx context.Context, p domain.Payment, key, requestHash string) (inserted bool, err error)

	// PaymentByKey reads the payment stored under an idempotency key, and
	// the hash of its request.
	PaymentByKey(ctx context.Context, key string) (p domain.Payment, requestHash string, found bool, err error)

	// LockPayment locks a payment's row until the transaction ends and
	// reads it with its attempts. It returns ErrNotFound if there is none.
	LockPayment(ctx context.Context, id string) (domain.Payment, []domain.Attempt, error)

	// ClaimDue finds one payment whose next action time has come and that
	// no worker holds, skipping rows that are locked right now. It stamps
	// the claim (token, and now + ttl by the database clock) and returns
	// the payment, locked, with its attempts.
	ClaimDue(ctx context.Context, token string, ttl time.Duration) (p domain.Payment, attempts []domain.Attempt, found bool, err error)

	// LockClaimed locks a payment the worker claimed before and extends
	// the claim. It returns ErrClaimLost if the claim is not this
	// worker's any more.
	LockClaimed(ctx context.Context, id, token string, ttl time.Duration) (domain.Payment, []domain.Attempt, error)

	// ReleaseClaim gives up the claim, if it is still this worker's.
	ReleaseClaim(ctx context.Context, id, token string) error

	// SavePayment stores what the state machine may change on a payment.
	SavePayment(ctx context.Context, p domain.Payment) error

	// InsertAttempt stores a new attempt. Storing the same one again
	// changes nothing.
	InsertAttempt(ctx context.Context, a domain.Attempt) error

	// SaveAttempt stores what the state machine may change on an attempt.
	SaveAttempt(ctx context.Context, a domain.Attempt) error

	// NoteInitiateCall records that an Initiate call for the attempt is
	// about to be sent.
	NoteInitiateCall(ctx context.Context, attemptID string) error

	// AppendHistory adds an entry to the payment's history. The same
	// sequence again changes nothing.
	AppendHistory(ctx context.Context, paymentID string, h domain.HistoryEntry) error

	// AppendOutbox adds an event to publish. The same payment and
	// sequence again changes nothing.
	AppendOutbox(ctx context.Context, e OutboxEvent) error

	// InsertInbox records that a provider event is being processed. It
	// reports false if the event_id is there already: a copy.
	InsertInbox(ctx context.Context, eventID, paymentID string) (fresh bool, err error)
}

// PaymentDetails is a payment as GET /v1/payments/{id} shows it.
type PaymentDetails struct {
	Payment  domain.Payment
	Attempts []domain.Attempt
	History  []domain.HistoryEntry
}

// OutboxEvent is one payment event on its way to the outbox.
type OutboxEvent struct {
	EventID   string
	PaymentID string
	Sequence  int64
	// Payload is the event as it goes on the wire.
	Payload []byte
}

// OutboxRow is one claimed row of the outbox.
type OutboxRow struct {
	ID        int64
	EventID   string
	PaymentID string
	Sequence  int64
	Payload   []byte
	CreatedAt time.Time
}

// OutboxStats describes the backlog of the outbox.
type OutboxStats struct {
	// Pending is the number of rows not yet sent.
	Pending int64
	// OldestAge is the age of the oldest of them, zero if there is none.
	OldestAge time.Duration
}

// Outbox is what the relay needs. The relay publishes with no transaction
// open, so each method is a transaction of its own.
type Outbox interface {
	// ClaimOutbox claims up to limit rows for ttl, oldest first, at most
	// one per payment: for each payment only its earliest unsent row can
	// be claimed, and not while a claim on it is live. That keeps one
	// payment's events in order with any number of relays.
	ClaimOutbox(ctx context.Context, token string, limit int, ttl time.Duration) ([]OutboxRow, error)

	// MarkOutboxSent marks rows as sent after the broker acknowledged
	// them. Only rows still under this claim are marked; the number says
	// how many.
	MarkOutboxSent(ctx context.Context, token string, ids []int64) (int64, error)

	// ReleaseOutbox gives up the claim on rows that were not sent, so
	// that they can be claimed again at once.
	ReleaseOutbox(ctx context.Context, token string, ids []int64) error

	// OutboxStats measures the backlog.
	OutboxStats(ctx context.Context) (OutboxStats, error)
}

// EventPublisher puts claimed outbox rows on the payment events topic.
type EventPublisher interface {
	// Publish sends every row, keyed by its payment, and waits for the
	// broker. The answer has one entry per row, in the same order: nil if
	// the broker acknowledged the row. A row without acknowledgement may
	// still have been written; publishing it again is right.
	Publish(ctx context.Context, rows []OutboxRow) []error
}

// InitiateRequest starts one attempt at one provider.
type InitiateRequest struct {
	// AttemptID is also the idempotency key the provider sees.
	AttemptID       string
	PaymentID       string
	Provider        string
	Direction       domain.Direction
	AmountMinor     int64
	Currency        string
	Method          domain.Method
	InstrumentToken domain.InstrumentToken
}

// InitiateAnswer is the provider's own answer to Initiate.
type InitiateAnswer struct {
	// Accepted: the provider took the request. Otherwise it declined.
	Accepted    bool
	ProviderRef string
	// DeclineCode and RetryableElsewhere are set when declined.
	DeclineCode        string
	RetryableElsewhere bool
}

// StatusRequest asks what happened to an attempt.
type StatusRequest struct {
	AttemptID string
	Provider  string
}

// StatusAnswer is the provider's answer to a status question. Status is
// one of NOT_FOUND, PENDING, SUCCEEDED and FAILED.
type StatusAnswer struct {
	Status      domain.ProviderStatus
	ProviderRef string
	FailureCode string
}

// ProviderGateway is the door to the providers.
//
// The error carries the one distinction the saga depends on. An error
// that is ErrProviderUnavailable means the provider did not take the
// request: retrying and falling back are safe. Any other error, a
// timeout included, means the outcome is unknown.
type ProviderGateway interface {
	Initiate(ctx context.Context, r InitiateRequest) (InitiateAnswer, error)
	GetStatus(ctx context.Context, r StatusRequest) (StatusAnswer, error)
}

// RiskDecision is the answer of the risk check.
type RiskDecision struct {
	Allowed bool
	Reason  string
}

// RiskChecker decides whether a payment may go on. An error means "no
// answer": the payment waits and the check is asked again.
type RiskChecker interface {
	Check(ctx context.Context, p domain.Payment) (RiskDecision, error)
}

// AllowAll is the risk check of this version: it allows every payment.
type AllowAll struct{}

// Check implements RiskChecker.
func (AllowAll) Check(context.Context, domain.Payment) (RiskDecision, error) {
	return RiskDecision{Allowed: true, Reason: "no risk check is configured"}, nil
}

// Clock tells the process time. It only measures durations; every time
// that is stored comes from the database clock.
type Clock interface {
	Now() time.Time
}

// SystemClock is the real clock.
type SystemClock struct{}

// Now implements Clock.
func (SystemClock) Now() time.Time { return time.Now() }

// IDGenerator makes identifiers: for payments, attempts, events and claims.
type IDGenerator interface {
	NewID() string
}

// RandomIDs makes random UUIDs (version 4).
type RandomIDs struct{}

// NewID implements IDGenerator.
func (RandomIDs) NewID() string {
	var b [16]byte
	// crypto/rand.Read never fails; it aborts the program instead.
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40 // version 4
	b[8] = b[8]&0x3f | 0x80 // variant of RFC 9562
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}

// Steps of the saga, as the label of the duration metric.
const (
	StepRiskCheck = "risk_check"
	StepInitiate  = "initiate"
	StepStatus    = "status"
)

// Results of a provider event, as the label of the counter.
const (
	EventApplied       = "applied"
	EventDuplicate     = "duplicate"
	EventContradiction = "contradiction"
	EventInvalid       = "invalid"
)

// Metrics receives what the service counts. It is a port so that this
// package does not depend on a metrics library. Every method is called
// after the transaction it reports on has committed.
type Metrics interface {
	// PaymentState is called each time a payment enters a state:
	// payd_payments_total{direction,state}.
	PaymentState(direction domain.Direction, state domain.PaymentState)
	// AttemptOutcome is called each time an attempt enters a state other
	// than INITIATING, with the state in lower case:
	// payd_attempts_total{provider,outcome}.
	AttemptOutcome(provider, outcome string)
	// SagaStep reports how long one call to the outside took, with one
	// of the Step constants: payd_saga_step_duration_seconds{step}.
	SagaStep(step string, d time.Duration)
	// ProviderEvent is called once per consumed provider event, with one
	// of the Event constants: payd_provider_events_total{result}.
	ProviderEvent(result string)
	// OutboxBacklog sets payd_outbox_pending and payd_outbox_oldest_age_seconds.
	OutboxBacklog(pending int64, oldestAge time.Duration)
	// NeedsReview sets payd_payments_needs_review.
	NeedsReview(count int64)
	// LedgerImbalance sets payd_ledger_imbalance_minor{currency}.
	LedgerImbalance(currency string, sumMinor int64)
}

// NopMetrics discards everything.
type NopMetrics struct{}

// PaymentState implements Metrics.
func (NopMetrics) PaymentState(domain.Direction, domain.PaymentState) {}

// AttemptOutcome implements Metrics.
func (NopMetrics) AttemptOutcome(string, string) {}

// SagaStep implements Metrics.
func (NopMetrics) SagaStep(string, time.Duration) {}

// ProviderEvent implements Metrics.
func (NopMetrics) ProviderEvent(string) {}

// OutboxBacklog implements Metrics.
func (NopMetrics) OutboxBacklog(int64, time.Duration) {}

// NeedsReview implements Metrics.
func (NopMetrics) NeedsReview(int64) {}

// LedgerImbalance implements Metrics.
func (NopMetrics) LedgerImbalance(string, int64) {}
