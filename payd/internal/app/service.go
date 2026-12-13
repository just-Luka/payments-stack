package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// Defaults of the saga runner's side of the service.
const (
	// DefaultClaimTTL is how long a worker's claim on a payment holds if
	// the worker dies. It must be longer than a call to the gateway and
	// storing its answer take together.
	DefaultClaimTTL = time.Minute
	// DefaultCallTimeout bounds one call to the gateway or the risk check.
	DefaultCallTimeout = 10 * time.Second
	// DefaultMaxCalls bounds the calls made under one claim, so that one
	// payment cannot keep a worker for ever.
	DefaultMaxCalls = 6
)

// Config is what the service needs. Store, Gateway and Routes are required.
type Config struct {
	Store   PaymentStore
	Gateway ProviderGateway
	Routes  domain.Routes
	// Outbox is only read for the backlog gauges. Optional.
	Outbox Outbox
	// Risk defaults to AllowAll.
	Risk RiskChecker
	// Policy defaults to domain.DefaultPolicy.
	Policy  domain.Policy
	Clock   Clock
	IDs     IDGenerator
	Metrics Metrics
	Logger  *slog.Logger
	// Jitter returns a random number in [0, 1) for the back-off.
	Jitter func() float64

	ClaimTTL    time.Duration
	CallTimeout time.Duration
	MaxCalls    int
	// Stop is closed when the service shuts down. A worker then finishes
	// the call it is in and starts no further one. Optional.
	Stop <-chan struct{}
}

// Service holds the use cases.
type Service struct {
	cfg     Config
	machine domain.Machine
}

// New checks the configuration and fills in the defaults.
func New(cfg Config) (*Service, error) {
	if cfg.Store == nil || cfg.Gateway == nil {
		return nil, errors.New("app: store and gateway are required")
	}
	if cfg.Routes.Version() == "" {
		return nil, errors.New("app: a routing table is required")
	}
	if cfg.Policy == (domain.Policy{}) {
		cfg.Policy = domain.DefaultPolicy()
	}
	if err := cfg.Policy.Validate(); err != nil {
		return nil, fmt.Errorf("app: %w", err)
	}
	if cfg.Risk == nil {
		cfg.Risk = AllowAll{}
	}
	if cfg.Clock == nil {
		cfg.Clock = SystemClock{}
	}
	if cfg.IDs == nil {
		cfg.IDs = RandomIDs{}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NopMetrics{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Jitter == nil {
		cfg.Jitter = rand.Float64
	}
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = DefaultClaimTTL
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = DefaultCallTimeout
	}
	if cfg.MaxCalls <= 0 {
		cfg.MaxCalls = DefaultMaxCalls
	}
	if cfg.ClaimTTL <= cfg.CallTimeout {
		return nil, errors.New("app: the claim must outlive a call to the gateway")
	}
	return &Service{cfg: cfg, machine: domain.Machine{Policy: cfg.Policy}}, nil
}

// --- create and read ---------------------------------------------------------

// CreateRequest is what a client sends to create a payment.
type CreateRequest struct {
	IdempotencyKey  string
	AccountID       string
	Direction       domain.Direction
	AmountMinor     int64
	Currency        string
	Method          domain.Method
	InstrumentToken domain.InstrumentToken
}

// CreateResult is the stored payment. Replayed is true when the key had
// been used before, with the same request.
type CreateResult struct {
	Payment  domain.Payment
	Replayed bool
}

// CreatePayment stores a deposit or a withdrawal and returns. It never
// calls a provider; the saga runner does the rest.
//
// The same key with the same request returns the stored payment, however
// many copies arrive at once. For a withdrawal the payment and the hold on
// the funds are stored together, or neither is.
func (s *Service) CreatePayment(ctx context.Context, r CreateRequest) (CreateResult, error) {
	if !domain.ValidIdempotencyKey(r.IdempotencyKey) {
		reason := "must be 1 to 128 visible ASCII characters"
		if r.IdempotencyKey == "" {
			reason = "is required"
		}
		return CreateResult{}, &domain.ValidationError{Field: "Idempotency-Key", Reason: reason}
	}
	fresh := domain.Payment{
		AccountID:       r.AccountID,
		Direction:       r.Direction,
		AmountMinor:     r.AmountMinor,
		Currency:        r.Currency,
		Method:          r.Method,
		InstrumentToken: r.InstrumentToken,
	}
	if err := fresh.ValidateNew(); err != nil {
		return CreateResult{}, err
	}
	hash := requestHash(fresh)

	var (
		out CreateResult
		obs observations
	)
	err := s.cfg.Store.InTx(ctx, func(tx Tx) error {
		out, obs = CreateResult{}, observations{}

		replay := func() (bool, error) {
			stored, storedHash, found, err := tx.PaymentByKey(ctx, r.IdempotencyKey)
			if err != nil || !found {
				return false, err
			}
			if storedHash != hash {
				return true, ErrIdempotencyConflict
			}
			out = CreateResult{Payment: stored, Replayed: true}
			return true, nil
		}
		// A repeat is answered from what is stored, also if the routing
		// table has changed since.
		if done, err := replay(); done || err != nil {
			return err
		}
		if !s.cfg.Routes.Has(fresh.Method, fresh.Currency) {
			return ErrNoRoute
		}

		p := fresh
		p.ID = s.cfg.IDs.NewID()
		res := s.machine.Apply(p, nil, domain.Event{Kind: domain.EventCreated, At: tx.Now()})
		inserted, err := tx.InsertPayment(ctx, res.Payment, r.IdempotencyKey, hash)
		if err != nil {
			return err
		}
		if !inserted {
			// Another request with this key won the race and has
			// committed. Its row is the answer.
			done, err := replay()
			if err == nil && !done {
				err = fmt.Errorf("%w: the idempotency key is taken but its payment cannot be read", ErrUnavailable)
			}
			return err
		}
		obs.note(p, nil, res)
		if _, err := s.execute(ctx, tx, res); err != nil {
			return err
		}
		out = CreateResult{Payment: res.Payment}
		return nil
	})
	if err != nil {
		return CreateResult{}, err
	}
	s.report(ctx, obs)
	return out, nil
}

// requestHash identifies the data of a create request, so that a repeat
// can be told from another request under the same key. The fields cannot
// contain the separator: validation has refused control characters.
func requestHash(p domain.Payment) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		"v1", p.AccountID, string(p.Direction), strconv.FormatInt(p.AmountMinor, 10),
		p.Currency, string(p.Method), p.InstrumentToken.Reveal(),
	}, "\x00")))
	return hex.EncodeToString(sum[:])
}

// GetPayment returns a payment with its attempts and its history.
func (s *Service) GetPayment(ctx context.Context, id string) (PaymentDetails, error) {
	id, ok := domain.NormaliseUUID(id)
	if !ok {
		// Something that is not an id names no payment.
		return PaymentDetails{}, ErrNotFound
	}
	return s.cfg.Store.Payment(ctx, id)
}

// GetBalances returns what an account has, per currency. An account the
// ledger has never seen is not found.
func (s *Service) GetBalances(ctx context.Context, accountID string) ([]ledger.Balance, error) {
	if !domain.ValidAccountID(accountID) {
		return nil, ErrNotFound
	}
	balances, err := s.cfg.Store.Ledger().Balances(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if len(balances) == 0 {
		return nil, ErrNotFound
	}
	return balances, nil
}

// --- the saga runner's step --------------------------------------------------

// Advance says what AdvancePayment did.
type Advance struct {
	// Claimed is false when no payment was due. The runner can then sleep.
	Claimed   bool
	PaymentID string
	// Calls is the number of calls made to the gateway and the risk check.
	Calls int
}

// outsideCall is one call to make with no transaction open.
type outsideCall struct {
	effect  domain.EffectKind
	payment domain.Payment
	attempt domain.Attempt
}

// AdvancePayment claims one due payment and moves it as far as it can go
// without waiting: risk check, routing, Initiate, status questions,
// fallback, and the deadline.
//
// It works in short transactions. The first claims the payment. Every
// call to the outside is made with no transaction open, and its answer is
// stored by a transaction that first checks that the claim is still this
// worker's. If the worker dies in between, the claim runs out and another
// worker repeats the call; the provider sees the same attempt id.
//
// The context should outlive a shutdown signal by the time of one call, so
// that an answer already on its way can still be stored.
//
// A worker can also stand still, for example in a long pause of the
// process. If that outlasts the claim, another worker carries the payment
// on, perhaps to another provider, and a call made on waking up would
// reach a provider the payment has left. So the worker measures its claim
// on its own clock, from before the transaction that took or renewed it,
// and makes a call only while at least the time limit of a call is left.
// The call is then over before the claim is. This narrows the gap to a
// pause between that check and the sending of the request, which the
// call's own deadline bounds; it cannot close it. The clock is the
// monotonic one of the process, which may not count the time a whole
// machine was suspended.
//
// After the stop signal the call in flight is finished and its answer
// stored, and no further call is started: the claim is released and the
// rest stays scheduled.
//
// ErrClaimLost means another worker took the payment over, and
// ErrClaimExpiring that this worker was too slow to call. Neither is a
// failure of the payment.
func (s *Service) AdvancePayment(ctx context.Context) (Advance, error) {
	token := s.cfg.IDs.NewID()
	var (
		out  Advance
		call *outsideCall
		obs  observations
	)
	// Read before the transaction: the claim then lasts at least as long
	// as this worker believes.
	claimed := s.cfg.Clock.Now()
	err := s.cfg.Store.InTx(ctx, func(tx Tx) error {
		out, call, obs = Advance{}, nil, observations{}
		p, attempts, found, err := tx.ClaimDue(ctx, token, s.cfg.ClaimTTL)
		if err != nil || !found {
			return err
		}
		out = Advance{Claimed: true, PaymentID: p.ID}
		res, err := s.apply(ctx, tx, p, attempts, domain.Event{Kind: domain.EventDue, At: tx.Now()}, &obs)
		if err != nil {
			return err
		}
		call, err = s.planCall(ctx, tx, res, token)
		return err
	})
	if err != nil {
		return Advance{}, err
	}
	s.report(ctx, obs)

	for call != nil {
		if left := s.cfg.ClaimTTL - s.cfg.Clock.Now().Sub(claimed); left < s.cfg.CallTimeout {
			// Nothing is called and nothing is stored. Releasing the
			// claim is not this worker's to do any more either: it runs
			// out, or it is another worker's already.
			return out, fmt.Errorf("payment %s: %w (%s of %s left, a call may take %s)",
				out.PaymentID, ErrClaimExpiring, max(left, 0).Round(time.Millisecond), s.cfg.ClaimTTL, s.cfg.CallTimeout)
		}
		event := s.perform(ctx, *call) // no transaction is open here
		out.Calls++
		mayCallAgain := out.Calls < s.cfg.MaxCalls && !s.stopping()

		var next *outsideCall
		renewed := s.cfg.Clock.Now() // the transaction below renews the claim
		err := s.cfg.Store.InTx(ctx, func(tx Tx) error {
			next, obs = nil, observations{}
			p, attempts, err := tx.LockClaimed(ctx, out.PaymentID, token, s.cfg.ClaimTTL)
			if err != nil {
				return err
			}
			event.At = tx.Now()
			res, err := s.apply(ctx, tx, p, attempts, event, &obs)
			if err != nil {
				return err
			}
			if !mayCallAgain {
				// Whatever is left stays scheduled; the next claim does it.
				return tx.ReleaseClaim(ctx, p.ID, token)
			}
			next, err = s.planCall(ctx, tx, res, token)
			return err
		})
		if err != nil {
			// The claim is left to run out. That is the back-off: a
			// payment whose answer cannot be stored is not called for
			// again at once.
			return out, fmt.Errorf("payment %s: %w", out.PaymentID, err)
		}
		s.report(ctx, obs)
		call, claimed = next, renewed
	}
	return out, nil
}

// stopping reports whether the service is shutting down.
func (s *Service) stopping() bool {
	select {
	case <-s.cfg.Stop:
		return true
	default:
		return false
	}
}

// planCall picks the call the state machine asked for, if any. Without
// one the claim has done its work and is given up.
func (s *Service) planCall(ctx context.Context, tx Tx, res domain.Result, token string) (*outsideCall, error) {
	for _, e := range res.Effects {
		switch e.Kind {
		case domain.EffectCallRisk:
			return &outsideCall{effect: e.Kind, payment: res.Payment}, nil
		case domain.EffectCallInitiate, domain.EffectCallStatus:
			a, ok := attemptByID(res.Attempts, e.AttemptID)
			if !ok {
				return nil, fmt.Errorf("payment %s: no attempt %s to call for", res.Payment.ID, e.AttemptID)
			}
			if e.Kind == domain.EffectCallInitiate {
				// Counted before the call is sent, so that a call whose
				// answer is lost still shows.
				if err := tx.NoteInitiateCall(ctx, a.ID); err != nil {
					return nil, err
				}
			}
			return &outsideCall{effect: e.Kind, payment: res.Payment, attempt: a}, nil
		}
	}
	return nil, tx.ReleaseClaim(ctx, res.Payment.ID, token)
}

// perform makes one call to the outside and turns its answer into an
// event for the state machine. It never fails: no answer is an answer too.
//
// The time limit starts here, before anything else. A worker that is
// paused between this line and the sending of the request finds its
// deadline passed, and the request does not go out.
func (s *Service) perform(ctx context.Context, c outsideCall) domain.Event {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	start := s.cfg.Clock.Now()
	log := s.cfg.Logger.With(slog.String("payment_id", c.payment.ID))

	event := domain.Event{AttemptID: c.attempt.ID, Jitter: s.cfg.Jitter()}
	var step string
	switch c.effect {
	case domain.EffectCallRisk:
		step = StepRiskCheck
		event.Kind = domain.EventRiskDecided
		decision, err := s.cfg.Risk.Check(ctx, c.payment)
		event.Reason = decision.Reason
		switch {
		case err != nil:
			log.WarnContext(ctx, "the risk check did not answer", slog.Any("error", err))
			event.Risk = domain.RiskUnavailable
		case decision.Allowed:
			event.Risk = domain.RiskAllowed
		default:
			event.Risk = domain.RiskRefused
		}

	case domain.EffectCallInitiate:
		step = StepInitiate
		event.Kind = domain.EventInitiateAnswered
		answer, err := s.cfg.Gateway.Initiate(ctx, InitiateRequest{
			AttemptID:       c.attempt.ID,
			PaymentID:       c.payment.ID,
			Provider:        c.attempt.Provider,
			Direction:       c.payment.Direction,
			AmountMinor:     c.payment.AmountMinor,
			Currency:        c.payment.Currency,
			Method:          c.payment.Method,
			InstrumentToken: c.payment.InstrumentToken,
		})
		switch {
		case errors.Is(err, ErrProviderUnavailable):
			event.Initiate = domain.InitiateUnavailable
		case err != nil:
			event.Initiate = domain.InitiateUnknown
		case answer.Accepted:
			event.Initiate = domain.InitiateAccepted
			event.ProviderRef = clean(answer.ProviderRef, maxProviderRef)
		case answer.RetryableElsewhere:
			event.Initiate = domain.InitiateDeclinedRetryable
			event.Code = clean(answer.DeclineCode, maxCode)
		default:
			event.Initiate = domain.InitiateDeclinedFinal
			event.Code = clean(answer.DeclineCode, maxCode)
		}
		if err != nil {
			log.WarnContext(ctx, "initiate got no answer from the provider",
				slog.String("attempt_id", c.attempt.ID), slog.String("provider", c.attempt.Provider),
				slog.Bool("outcome_unknown", event.Initiate == domain.InitiateUnknown), slog.Any("error", err))
		}

	default:
		step = StepStatus
		event.Kind = domain.EventStatusAnswered
		answer, err := s.cfg.Gateway.GetStatus(ctx, StatusRequest{AttemptID: c.attempt.ID, Provider: c.attempt.Provider})
		event.ProviderRef, event.Code = clean(answer.ProviderRef, maxProviderRef), clean(answer.FailureCode, maxCode)
		switch {
		case err != nil:
			log.WarnContext(ctx, "the status question got no answer",
				slog.String("attempt_id", c.attempt.ID), slog.String("provider", c.attempt.Provider), slog.Any("error", err))
			event.Status = domain.StatusUnavailable
		case answer.Status == domain.StatusNotFound, answer.Status == domain.StatusPending,
			answer.Status == domain.StatusSucceeded, answer.Status == domain.StatusFailed:
			event.Status = answer.Status
		default:
			// A status the core does not know is no answer.
			event.Status = domain.StatusUnavailable
		}
	}
	s.cfg.Metrics.SagaStep(step, s.cfg.Clock.Now().Sub(start))
	return event
}

// Limits on what a provider's answer may put into the database, the same
// as for provider events.
const (
	maxProviderRef = 128
	maxCode        = 64
)

// clean makes a string from outside safe to store: PostgreSQL takes
// neither broken UTF-8 nor the character U+0000, and an answer that
// cannot be stored would be asked for again and again.
//
// The limit counts characters, as the schema of the provider events does.
func clean(s string, limit int) string {
	s = strings.ReplaceAll(strings.ToValidUTF8(s, "?"), "\x00", "")
	if utf8.RuneCountInString(s) > limit {
		s = string([]rune(s)[:limit])
	}
	return s
}

// --- provider events ---------------------------------------------------------

// ProviderEvent is one normalised provider event, as read from the topic.
type ProviderEvent struct {
	EventID     string
	Provider    string
	AttemptID   string
	PaymentID   string
	ProviderRef string
	// Status is PENDING, SUCCEEDED or FAILED.
	Status      string
	FailureCode string
	AmountMinor int64
	Currency    string
}

// EventResult says what became of a provider event. Outcome is one of the
// Event constants. Reason is set when the event is invalid.
type EventResult struct {
	Outcome string
	Reason  string
}

// errUnknownPayment rolls the transaction of an event back when its
// payment does not exist.
var errUnknownPayment = errors.New("unknown payment")

// ApplyProviderEvent takes one provider event in, in one transaction: the
// inbox row, the payment's new state, the ledger transfer, the history and
// the outbox row are stored together or not at all.
//
// An event that was seen before is a duplicate and changes nothing. An
// event that can never be processed (malformed, or for a payment that does
// not exist) is invalid, and nothing of it is kept; the caller sends it to
// the dead-letter topic. An error means the failure is not the event's
// fault: the caller tries again and commits no offset.
func (s *Service) ApplyProviderEvent(ctx context.Context, e ProviderEvent) (EventResult, error) {
	event, reason := toDomainEvent(&e)
	if reason != "" {
		s.cfg.Metrics.ProviderEvent(EventInvalid)
		return EventResult{Outcome: EventInvalid, Reason: reason}, nil
	}

	var (
		out EventResult
		obs observations
	)
	err := s.cfg.Store.InTx(ctx, func(tx Tx) error {
		out, obs = EventResult{}, observations{}
		fresh, err := tx.InsertInbox(ctx, e.EventID, e.PaymentID)
		if err != nil {
			return err
		}
		if !fresh {
			out.Outcome = EventDuplicate
			return nil
		}
		// The row lock puts this event in line with the saga runner and
		// with other events of the payment.
		p, attempts, err := tx.LockPayment(ctx, e.PaymentID)
		if errors.Is(err, ErrNotFound) {
			return errUnknownPayment
		}
		if err != nil {
			return err
		}
		event.At = tx.Now()
		res, err := s.apply(ctx, tx, p, attempts, event, &obs)
		if err != nil {
			return err
		}
		out.Outcome = EventApplied
		if res.Verdict == domain.Contradiction {
			out.Outcome = EventContradiction
		}
		return nil
	})
	switch {
	case errors.Is(err, errUnknownPayment):
		out = EventResult{Outcome: EventInvalid, Reason: "the payment does not exist"}
	case err != nil:
		return EventResult{}, fmt.Errorf("provider event %s: %w", e.EventID, err)
	}
	s.cfg.Metrics.ProviderEvent(out.Outcome)
	s.report(ctx, obs)
	if out.Outcome == EventContradiction {
		s.cfg.Logger.WarnContext(ctx, "a provider event contradicts what is known",
			slog.String("payment_id", e.PaymentID), slog.String("event_id", e.EventID),
			slog.String("attempt_id", e.AttemptID), slog.String("status", e.Status))
	}
	return out, nil
}

// characters is the length of s as the schema of the events counts it: in
// characters, not in bytes. A text outside ASCII has more bytes than
// characters, and the schema allows it.
func characters(s string) int { return utf8.RuneCountInString(s) }

// toDomainEvent checks a provider event and turns it into the state
// machine's form. The consumer validates against the schema first; this is
// the second line, so that nothing malformed reaches the database.
func toDomainEvent(e *ProviderEvent) (event domain.Event, reason string) {
	var ok bool
	switch {
	case characters(e.EventID) < 3 || characters(e.EventID) > 200 || strings.ContainsRune(e.EventID, 0):
		return event, "event_id must be 3 to 200 characters"
	case !domain.ValidProvider(e.Provider):
		return event, "provider is not a provider name"
	case e.AmountMinor < 1:
		return event, "amount_minor must be at least 1"
	case !domain.ValidCurrency(e.Currency):
		return event, "currency must be three upper-case letters"
	case characters(e.ProviderRef) > maxProviderRef || characters(e.FailureCode) > maxCode:
		return event, "provider_ref or failure_code is too long"
	case strings.ContainsRune(e.ProviderRef, 0) || strings.ContainsRune(e.FailureCode, 0):
		return event, "a string contains the character U+0000"
	}
	if e.PaymentID, ok = domain.NormaliseUUID(e.PaymentID); !ok {
		return event, "payment_id is not a UUID"
	}
	if e.AttemptID, ok = domain.NormaliseUUID(e.AttemptID); !ok {
		return event, "attempt_id is not a UUID"
	}
	event = domain.Event{
		Kind:        domain.EventProviderEvent,
		EventID:     e.EventID,
		Provider:    e.Provider,
		AttemptID:   e.AttemptID,
		ProviderRef: e.ProviderRef,
		Code:        e.FailureCode,
		AmountMinor: e.AmountMinor,
		Currency:    e.Currency,
	}
	switch e.Status {
	case "PENDING":
		event.Status = domain.StatusPending
	case "SUCCEEDED":
		event.Status = domain.StatusSucceeded
	case "FAILED":
		event.Status = domain.StatusFailed
	default:
		return event, "status must be PENDING, SUCCEEDED or FAILED"
	}
	return event, ""
}

// --- gauges ------------------------------------------------------------------

// RefreshGauges measures what the service shows as gauges: the outbox
// backlog, the payments that wait for a person, and the ledger's sums per
// currency, which must all be zero. It is meant to be called every few
// seconds.
func (s *Service) RefreshGauges(ctx context.Context) error {
	if s.cfg.Outbox != nil {
		stats, err := s.cfg.Outbox.OutboxStats(ctx)
		if err != nil {
			return err
		}
		s.cfg.Metrics.OutboxBacklog(stats.Pending, stats.OldestAge)
	}
	waiting, err := s.cfg.Store.NeedsReview(ctx)
	if err != nil {
		return err
	}
	s.cfg.Metrics.NeedsReview(waiting)

	totals, err := s.cfg.Store.Ledger().Totals(ctx)
	if err != nil {
		return err
	}
	for _, t := range totals {
		s.cfg.Metrics.LedgerImbalance(t.Currency, t.SumMinor)
		if t.SumMinor != 0 {
			s.cfg.Logger.ErrorContext(ctx, "the ledger does not balance",
				slog.String("currency", t.Currency), slog.Int64("sum_minor", t.SumMinor))
		}
	}
	return nil
}

// --- the state machine's effects ---------------------------------------------

// apply feeds one event to the state machine and stores everything it
// answers, in the caller's transaction. When the machine asks for a route,
// the routing table is consulted and its answer is fed back at once, so a
// failed attempt and its consequence (the next attempt, or the failed
// payment with its released hold) commit together.
func (s *Service) apply(ctx context.Context, tx Tx, p domain.Payment, attempts []domain.Attempt, e domain.Event, obs *observations) (domain.Result, error) {
	res := s.machine.Apply(p, attempts, e)
	if res.Verdict == domain.Ignored {
		return res, nil
	}
	obs.note(p, attempts, res)

	if res.Payment != p {
		if err := tx.SavePayment(ctx, res.Payment); err != nil {
			return res, err
		}
	}
	for _, a := range res.Attempts {
		// A new attempt is stored by its own effect.
		if before, existed := attemptByID(attempts, a.ID); existed && before != a {
			if err := tx.SaveAttempt(ctx, a); err != nil {
				return res, err
			}
		}
	}
	chooseRoute, err := s.execute(ctx, tx, res)
	if err != nil || !chooseRoute {
		return res, err
	}

	next := domain.Event{Kind: domain.EventRouteExhausted, At: e.At}
	provider, reason, ok := s.cfg.Routes.Next(res.Payment.Method, res.Payment.Currency, res.Attempts)
	next.Reason = reason
	if ok {
		next.Kind = domain.EventRouteChosen
		next.Provider = provider
		next.AttemptID = s.cfg.IDs.NewID()
	}
	followed, err := s.apply(ctx, tx, res.Payment, res.Attempts, next, obs)
	if err != nil {
		return followed, err
	}
	if followed.Verdict == domain.Ignored {
		// The machine did not want a route after all; the first answer stands.
		return res, nil
	}
	followed.Verdict = res.Verdict
	return followed, nil
}

// execute carries out the effects of one answer of the state machine. It
// reports whether the machine asked for a route.
func (s *Service) execute(ctx context.Context, tx Tx, res domain.Result) (chooseRoute bool, err error) {
	p := res.Payment
	for _, e := range res.Effects {
		switch e.Kind {
		case domain.EffectHoldFunds:
			err = s.post(ctx, tx, p, ledger.WithdrawalHold, "")
		case domain.EffectSettleDeposit:
			err = s.post(ctx, tx, p, ledger.DepositSettle, e.Provider)
		case domain.EffectSettleWithdrawal:
			err = s.post(ctx, tx, p, ledger.WithdrawalSettle, e.Provider)
		case domain.EffectReleaseHold:
			err = s.post(ctx, tx, p, ledger.WithdrawalRelease, "")
		case domain.EffectCreateAttempt:
			a, ok := attemptByID(res.Attempts, e.AttemptID)
			if !ok {
				return false, fmt.Errorf("payment %s: the new attempt %s is missing", p.ID, e.AttemptID)
			}
			err = tx.InsertAttempt(ctx, a)
		case domain.EffectRecordHistory:
			err = tx.AppendHistory(ctx, p.ID, e.History)
		case domain.EffectEmitPaymentEvent:
			var event OutboxEvent
			if event, err = s.outboxEvent(p, e); err == nil {
				err = tx.AppendOutbox(ctx, event)
			}
		case domain.EffectChooseRoute:
			chooseRoute = true
		case domain.EffectSchedule, domain.EffectCallRisk, domain.EffectCallInitiate, domain.EffectCallStatus:
			// The schedule is stored with the payment. The calls are
			// the saga runner's to make, outside the transaction.
		}
		if err != nil {
			return false, err
		}
	}
	return chooseRoute, nil
}

func (s *Service) post(ctx context.Context, tx Tx, p domain.Payment, kind ledger.Kind, provider string) error {
	_, err := tx.Ledger().Post(ctx, ledger.Transfer{
		PaymentID:   p.ID,
		Kind:        kind,
		ClientID:    p.AccountID,
		Provider:    provider,
		AmountMinor: p.AmountMinor,
		Currency:    p.Currency,
	})
	if errors.Is(err, ledger.ErrInsufficientFunds) && kind == ledger.WithdrawalHold {
		return ErrInsufficientFunds
	}
	if err != nil {
		return fmt.Errorf("payment %s: %s: %w", p.ID, kind, err)
	}
	return nil
}

// PaymentEvent is a payment event as it goes on the wire
// (api/events/payment-event.v1.schema.json).
type PaymentEvent struct {
	EventID       string `json:"event_id"`
	SchemaVersion int    `json:"schema_version"`
	Type          string `json:"type"`
	Sequence      int64  `json:"sequence"`
	PaymentID     string `json:"payment_id"`
	AccountID     string `json:"account_id"`
	Direction     string `json:"direction"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
	State         string `json:"state"`
	Provider      string `json:"provider,omitempty"`
	FailureCode   string `json:"failure_code,omitempty"`
	OccurredAt    string `json:"occurred_at"`
}

// TimeLayout is how times go on the wire: UTC with a Z, milliseconds shown.
const TimeLayout = "2006-01-02T15:04:05.000Z"

func (s *Service) outboxEvent(p domain.Payment, e domain.Effect) (OutboxEvent, error) {
	id := s.cfg.IDs.NewID()
	payload, err := json.Marshal(PaymentEvent{
		EventID:       id,
		SchemaVersion: 1,
		Type:          e.EventType,
		Sequence:      e.Sequence,
		PaymentID:     p.ID,
		AccountID:     p.AccountID,
		Direction:     string(p.Direction),
		AmountMinor:   p.AmountMinor,
		Currency:      p.Currency,
		State:         string(p.State),
		Provider:      e.Provider,
		FailureCode:   p.FailureCode,
		OccurredAt:    p.UpdatedAt.UTC().Format(TimeLayout),
	})
	if err != nil {
		return OutboxEvent{}, err
	}
	return OutboxEvent{EventID: id, PaymentID: p.ID, Sequence: e.Sequence, Payload: payload}, nil
}

func attemptByID(attempts []domain.Attempt, id string) (domain.Attempt, bool) {
	for _, a := range attempts {
		if a.ID == id {
			return a, true
		}
	}
	return domain.Attempt{}, false
}

// --- what is reported after a commit -----------------------------------------

// observations collects what a transaction changed. It is reported only
// after the commit: a transaction that rolls back did not happen.
type observations struct {
	states   []stateChange
	attempts []attemptChange
}

type stateChange struct {
	paymentID string
	direction domain.Direction
	from, to  domain.PaymentState
}

type attemptChange struct {
	paymentID, attemptID, provider string
	to                             domain.AttemptState
}

func (o *observations) note(p domain.Payment, attempts []domain.Attempt, res domain.Result) {
	if res.Payment.State != p.State {
		o.states = append(o.states, stateChange{res.Payment.ID, res.Payment.Direction, p.State, res.Payment.State})
	}
	for _, a := range res.Attempts {
		before, existed := attemptByID(attempts, a.ID)
		if (!existed || before.State != a.State) && a.State != domain.AttemptInitiating {
			o.attempts = append(o.attempts, attemptChange{a.PaymentID, a.ID, a.Provider, a.State})
		}
	}
}

func (s *Service) report(ctx context.Context, obs observations) {
	for _, c := range obs.attempts {
		s.cfg.Metrics.AttemptOutcome(c.provider, strings.ToLower(string(c.to)))
		s.cfg.Logger.InfoContext(ctx, "attempt changed state",
			slog.String("payment_id", c.paymentID), slog.String("attempt_id", c.attemptID),
			slog.String("provider", c.provider), slog.String("state", string(c.to)))
	}
	for _, c := range obs.states {
		s.cfg.Metrics.PaymentState(c.direction, c.to)
		s.cfg.Logger.InfoContext(ctx, "payment changed state",
			slog.String("payment_id", c.paymentID), slog.String("from", string(c.from)), slog.String("state", string(c.to)))
	}
}
