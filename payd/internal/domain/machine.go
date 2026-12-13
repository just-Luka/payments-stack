package domain

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// Policy holds the numbers of the saga: how long to wait and how often to
// try. Scheduled times are never later than the payment's deadline.
type Policy struct {
	// PaymentDeadline is how long after its creation a payment that is
	// still not final goes to review.
	PaymentDeadline time.Duration
	// StatusAfter is how long an accepted attempt may stay without news
	// before the provider is asked for its status, and how long to wait
	// between two such questions.
	StatusAfter time.Duration
	// UnknownRetry is the wait before the first status question for an
	// attempt whose outcome is unknown. It doubles up to StatusAfter.
	UnknownRetry time.Duration
	// MaxInitiateTries is how often Initiate may come back as "the
	// provider did not take it" before the attempt is given up.
	MaxInitiateTries int
	// InitiateBackoff is the wait after the first such answer. It doubles
	// up to InitiateBackoffMax.
	InitiateBackoff    time.Duration
	InitiateBackoffMax time.Duration
	// RiskRetry is the wait before the risk check is asked again after it
	// could not answer.
	RiskRetry time.Duration
	// NotFoundAfter is how long an attempt must have been UNKNOWN before
	// a provider's "not found" is believed. A request can still be in a
	// queue or on its way when the first status question is answered, so
	// this must be longer than the gateway's time limit for a provider
	// call, with a margin. At or above PaymentDeadline no "not found" for
	// an unknown attempt is ever believed: such a payment goes to review
	// at its deadline.
	NotFoundAfter time.Duration
}

// DefaultPolicy returns the numbers of the contract.
func DefaultPolicy() Policy {
	return Policy{
		PaymentDeadline:    15 * time.Minute,
		StatusAfter:        30 * time.Second,
		UnknownRetry:       2 * time.Second,
		MaxInitiateTries:   4,
		InitiateBackoff:    500 * time.Millisecond,
		InitiateBackoffMax: 8 * time.Second,
		RiskRetry:          2 * time.Second,
		NotFoundAfter:      30 * time.Second,
	}
}

// Validate refuses numbers the saga cannot work with.
func (p Policy) Validate() error {
	switch {
	case p.PaymentDeadline <= 0, p.StatusAfter <= 0, p.UnknownRetry <= 0,
		p.InitiateBackoff <= 0, p.InitiateBackoffMax <= 0, p.RiskRetry <= 0, p.NotFoundAfter <= 0:
		return errors.New("policy: every duration must be greater than 0")
	case p.MaxInitiateTries < 1:
		return errors.New("policy: at least one try to initiate is required")
	case p.InitiateBackoffMax < p.InitiateBackoff:
		return errors.New("policy: the longest back-off is shorter than the first")
	}
	return nil
}

// backoff returns the n-th wait (n from 1): first doubled n-1 times, at
// most longest, and of that a half plus a random part of the other half.
// The random part keeps many payments that failed together from coming
// back together. jitter is in [0, 1) and comes from the caller.
func backoff(first, longest time.Duration, n int, jitter float64) time.Duration {
	wait := first
	for i := 1; i < n && wait < longest; i++ {
		wait *= 2
	}
	wait = min(wait, longest)
	jitter = min(max(jitter, 0), 1)
	return wait/2 + time.Duration(jitter*float64(wait/2))
}

// EventKind names what happened.
type EventKind int

// The events the state machine understands.
const (
	// EventCreated: the client's request was accepted.
	EventCreated EventKind = iota + 1
	// EventDue: the payment's next action time has come. The answer says
	// what the runner has to do now.
	EventDue
	// EventRiskDecided: the risk check answered (see Event.Risk).
	EventRiskDecided
	// EventRouteChosen: the routing table named the next provider.
	EventRouteChosen
	// EventRouteExhausted: the routing table has no provider left.
	EventRouteExhausted
	// EventInitiateAnswered: the gateway answered Initiate (see Event.Initiate).
	EventInitiateAnswered
	// EventStatusAnswered: the gateway answered GetStatus (see Event.Status).
	EventStatusAnswered
	// EventProviderEvent: a provider's webhook, as a normalised event.
	EventProviderEvent
	// EventDeadlinePassed: the payment's deadline has come.
	EventDeadlinePassed
)

// RiskOutcome is the answer of the risk check.
type RiskOutcome int

// What the risk check can say.
const (
	RiskAllowed RiskOutcome = iota + 1
	RiskRefused
	// RiskUnavailable: the check could not answer; ask again later.
	RiskUnavailable
)

// InitiateOutcome is how an Initiate call ended.
type InitiateOutcome int

// The ways an Initiate call can end.
const (
	InitiateAccepted InitiateOutcome = iota + 1
	// InitiateDeclinedRetryable: this provider refused, another may take it.
	InitiateDeclinedRetryable
	// InitiateDeclinedFinal: the payment itself was refused.
	InitiateDeclinedFinal
	// InitiateUnavailable: the provider did not take the request.
	InitiateUnavailable
	// InitiateUnknown: the request may have reached the provider.
	InitiateUnknown
)

// ProviderStatus is what a provider says about an attempt, in a status
// answer or in an event.
type ProviderStatus int

// The statuses of an attempt at a provider.
const (
	StatusNotFound ProviderStatus = iota + 1
	StatusPending
	StatusSucceeded
	StatusFailed
	// StatusUnavailable: the question itself got no answer.
	StatusUnavailable
)

func (s ProviderStatus) String() string {
	switch s {
	case StatusNotFound:
		return "NOT_FOUND"
	case StatusPending:
		return "PENDING"
	case StatusSucceeded:
		return "SUCCEEDED"
	case StatusFailed:
		return "FAILED"
	case StatusUnavailable:
		return "UNAVAILABLE"
	}
	return "UNSPECIFIED"
}

// Event is one thing that happened to a payment. Which fields are set
// depends on Kind.
type Event struct {
	Kind EventKind
	// At is the time of the database clock when the event is applied.
	At time.Time

	// Risk and Reason: EventRiskDecided.
	Risk RiskOutcome
	// Reason: EventRiskDecided, EventRouteChosen, EventRouteExhausted.
	Reason string

	// AttemptID: the new attempt's id for EventRouteChosen; the attempt
	// the answer or event belongs to otherwise.
	AttemptID string
	// Provider: EventRouteChosen, EventProviderEvent.
	Provider string

	// Initiate: EventInitiateAnswered.
	Initiate InitiateOutcome
	// Status: EventStatusAnswered, EventProviderEvent.
	Status ProviderStatus
	// ProviderRef and Code (decline or failure code) come with answers
	// and provider events.
	ProviderRef string
	Code        string
	// Jitter is a random number in [0, 1) for the back-off, passed in so
	// that the machine stays a pure function.
	Jitter float64

	// EventID, AmountMinor and Currency: EventProviderEvent.
	EventID     string
	AmountMinor int64
	Currency    string
}

// EffectKind names one thing the caller must do.
type EffectKind int

// The effects. The ledger effects move money; the caller executes them in
// the transaction that stores the new state.
const (
	// EffectHoldFunds: WITHDRAWAL_HOLD.
	EffectHoldFunds EffectKind = iota + 1
	// EffectSettleDeposit: DEPOSIT_SETTLE from Provider's clearing account.
	EffectSettleDeposit
	// EffectSettleWithdrawal: WITHDRAWAL_SETTLE to Provider's clearing account.
	EffectSettleWithdrawal
	// EffectReleaseHold: WITHDRAWAL_RELEASE.
	EffectReleaseHold
	// EffectCreateAttempt: store the new attempt AttemptID.
	EffectCreateAttempt
	// EffectChooseRoute: ask the routing table and come back with
	// EventRouteChosen or EventRouteExhausted, in the same transaction.
	EffectChooseRoute
	// EffectCallRisk: ask the risk check, with no transaction open.
	EffectCallRisk
	// EffectCallInitiate: call Initiate for AttemptID, with no transaction open.
	EffectCallInitiate
	// EffectCallStatus: call GetStatus for AttemptID, with no transaction open.
	EffectCallStatus
	// EffectRecordHistory: append History to the payment's history.
	EffectRecordHistory
	// EffectEmitPaymentEvent: write an outbox row of EventType with Sequence.
	EffectEmitPaymentEvent
	// EffectSchedule: look at the payment again at At.
	EffectSchedule
)

// Effect is one thing the caller must do. Each effect is idempotent: it
// carries its own key (a transfer kind, an attempt id, a sequence), so
// doing it twice changes nothing the second time.
type Effect struct {
	Kind      EffectKind
	AttemptID string
	// Provider: the clearing account for a settlement; for a payment
	// event the provider of the attempt that decided the outcome.
	Provider  string
	At        time.Time
	History   HistoryEntry
	EventType string
	Sequence  int64
}

// Verdict says what an event did.
type Verdict int

// The verdicts.
const (
	// Ignored: the event does not apply in this state. Nothing changed.
	Ignored Verdict = iota
	// Applied: the event was taken in.
	Applied
	// Contradiction: the event disagrees with what is already known. It
	// was recorded; nothing was reversed.
	Contradiction
)

// Result is the answer of the state machine.
type Result struct {
	Payment  Payment
	Attempts []Attempt
	Effects  []Effect
	Verdict  Verdict
}

// Types of payment events, as published.
const (
	TypeCreated     = "payment.created"
	TypeProcessing  = "payment.processing"
	TypeCompleted   = "payment.completed"
	TypeFailed      = "payment.failed"
	TypeNeedsReview = "payment.needs_review"
)

// Failure codes the core sets itself. Other codes come from providers.
const (
	CodeRiskRefused         = "risk_refused"
	CodeNoRoute             = "no_route"
	CodeDeclined            = "declined"
	CodeFailed              = "failed"
	CodeProviderUnavailable = "provider_unavailable"
	CodeNotFoundAtProvider  = "not_found_at_provider"
)

// Machine is the saga's state machine.
type Machine struct {
	Policy Policy
}

// Apply feeds one event to a payment. It returns the new state of the
// payment and of its attempts, and what the caller has to do. It changes
// nothing itself and reads no clock: the same input gives the same output.
//
// Every state takes every event. An event that does not apply is ignored,
// because events arrive late, twice and in any order.
func (m Machine) Apply(p Payment, attempts []Attempt, e Event) Result {
	s := &step{policy: m.Policy, at: e.At, p: p, attempts: slices.Clone(attempts)}
	switch e.Kind {
	case EventCreated:
		s.created()
	case EventDue:
		s.due()
	case EventRiskDecided:
		s.riskDecided(e)
	case EventRouteChosen:
		s.routeChosen(e)
	case EventRouteExhausted:
		s.routeExhausted(e)
	case EventInitiateAnswered:
		s.initiateAnswered(e)
	case EventStatusAnswered:
		s.statusAnswered(e)
	case EventProviderEvent:
		s.providerEvent(e)
	case EventDeadlinePassed:
		s.deadlinePassed()
	}
	if s.verdict == Ignored {
		return Result{Payment: p, Attempts: slices.Clone(attempts)}
	}
	if s.p != p {
		s.p.UpdatedAt = e.At
	}
	return Result{Payment: s.p, Attempts: s.attempts, Effects: s.effects, Verdict: s.verdict}
}

// step is one run of Apply.
type step struct {
	policy   Policy
	at       time.Time
	p        Payment
	attempts []Attempt
	effects  []Effect
	verdict  Verdict
}

// --- events ------------------------------------------------------------------

func (s *step) created() {
	if s.p.State != "" {
		return
	}
	s.verdict = Applied
	s.p.State = PaymentCreated
	s.p.CreatedAt = s.at
	s.p.Deadline = s.at.Add(s.policy.PaymentDeadline)
	if s.p.Direction == Withdrawal {
		// The hold comes first: if the funds are not there, the caller
		// stores nothing at all.
		s.effect(Effect{Kind: EffectHoldFunds})
	}
	s.history("payment.created", fmt.Sprintf("%s of %s %s by %s",
		s.p.Direction, FormatMinor(s.p.AmountMinor), s.p.Currency, s.p.Method))
	s.emit(TypeCreated, "")
	s.schedule(s.at)
}

func (s *step) due() {
	if s.p.State.Final() || s.p.State == "" {
		return
	}
	if !s.at.Before(s.p.Deadline) {
		s.deadlinePassed()
		return
	}
	s.verdict = Applied
	if s.p.State == PaymentCreated {
		s.effect(Effect{Kind: EffectCallRisk})
		return
	}
	live := s.live()
	switch {
	case live == nil:
		s.effect(Effect{Kind: EffectChooseRoute})
	case live.State == AttemptInitiating:
		s.effect(Effect{Kind: EffectCallInitiate, AttemptID: live.ID})
	default:
		s.effect(Effect{Kind: EffectCallStatus, AttemptID: live.ID})
	}
}

func (s *step) riskDecided(e Event) {
	if s.p.State != PaymentCreated {
		return
	}
	s.verdict = Applied
	switch e.Risk {
	case RiskAllowed:
		s.p.State = PaymentProcessing
		s.history("risk.allowed", e.Reason)
		s.emit(TypeProcessing, "")
		s.effect(Effect{Kind: EffectChooseRoute})
		s.schedule(s.at)
	case RiskRefused:
		s.history("risk.refused", e.Reason)
		s.fail(CodeRiskRefused, "")
	default:
		// No answer is not a refusal. Ask again; the deadline bounds it.
		s.schedule(s.at.Add(backoff(s.policy.RiskRetry, s.policy.RiskRetry, 1, e.Jitter)))
	}
}

func (s *step) routeChosen(e Event) {
	// A new attempt is allowed only when none is live and none succeeded:
	// that is the rule "at most one live attempt".
	if s.p.State != PaymentProcessing || s.live() != nil || e.AttemptID == "" || e.Provider == "" {
		return
	}
	for _, a := range s.attempts {
		// A provider is tried once per payment; an attempt id is never reused.
		if a.State == AttemptSucceeded || a.Provider == e.Provider || a.ID == e.AttemptID {
			return
		}
	}
	s.verdict = Applied
	s.attempts = append(s.attempts, Attempt{
		ID:            e.AttemptID,
		PaymentID:     s.p.ID,
		Seq:           len(s.attempts) + 1,
		Provider:      e.Provider,
		State:         AttemptInitiating,
		RoutingReason: e.Reason,
		CreatedAt:     s.at,
		UpdatedAt:     s.at,
	})
	// The attempt is stored before the provider hears of it, so that a
	// crash in between leaves a row to continue from.
	s.effect(Effect{Kind: EffectCreateAttempt, AttemptID: e.AttemptID})
	s.history("attempt.created", fmt.Sprintf("attempt %s at %s: %s", e.AttemptID, e.Provider, e.Reason))
	s.effect(Effect{Kind: EffectCallInitiate, AttemptID: e.AttemptID})
	s.schedule(s.at)
}

func (s *step) routeExhausted(e Event) {
	if s.p.State != PaymentProcessing || s.live() != nil {
		return
	}
	s.verdict = Applied
	code, provider := CodeNoRoute, ""
	if n := len(s.attempts); n > 0 {
		last := s.attempts[n-1]
		provider = last.Provider
		if last.FailureCode != "" {
			code = last.FailureCode
		}
	}
	s.history("route.exhausted", e.Reason)
	s.fail(code, provider)
}

func (s *step) initiateAnswered(e Event) {
	a := s.attempt(e.AttemptID)
	// An answer counts only for an attempt that still waits for it. A
	// provider event may have been faster; then the event's word stands.
	if a == nil || s.p.State != PaymentProcessing || a.State != AttemptInitiating {
		return
	}
	s.verdict = Applied
	a.UpdatedAt = s.at
	switch e.Initiate {
	case InitiateAccepted:
		a.State = AttemptAccepted
		a.ProviderRef = e.ProviderRef
		s.history("attempt.accepted", fmt.Sprintf("%s accepted attempt %s", a.Provider, a.ID))
		s.schedule(s.at.Add(s.policy.StatusAfter))

	case InitiateDeclinedRetryable:
		a.State = AttemptFailed
		a.FailureCode = orDefault(e.Code, CodeDeclined)
		s.history("attempt.declined", fmt.Sprintf("%s declined attempt %s (%s); another provider may take it",
			a.Provider, a.ID, a.FailureCode))
		s.fallBack()

	case InitiateDeclinedFinal:
		a.State = AttemptFailed
		a.FailureCode = orDefault(e.Code, CodeDeclined)
		s.history("attempt.declined", fmt.Sprintf("%s declined attempt %s (%s); the payment itself is refused",
			a.Provider, a.ID, a.FailureCode))
		s.fail(a.FailureCode, a.Provider)

	case InitiateUnavailable:
		a.InitiateTries++
		switch {
		case a.InitiateTries < s.policy.MaxInitiateTries:
			wait := backoff(s.policy.InitiateBackoff, s.policy.InitiateBackoffMax, a.InitiateTries, e.Jitter)
			s.history("attempt.unavailable", fmt.Sprintf("%s did not take attempt %s (try %d of %d)",
				a.Provider, a.ID, a.InitiateTries, s.policy.MaxInitiateTries))
			s.schedule(s.at.Add(wait))
		case a.InitiateCalls > a.InitiateTries:
			// More calls were sent than answers stored: an earlier call
			// (before a crash, or under a claim that was lost) may have
			// reached the provider. "Did not take it" now does not undo
			// that, so the provider must be asked before anyone else is
			// tried.
			a.State = AttemptUnknown
			s.history("attempt.unknown", fmt.Sprintf(
				"%s did not take attempt %s (try %d of %d), but an earlier call has no stored answer; asking for the status",
				a.Provider, a.ID, a.InitiateTries, s.policy.MaxInitiateTries))
			s.schedule(s.at.Add(s.statusWait(a, e.Jitter)))
		default:
			a.State = AttemptFailed
			a.FailureCode = CodeProviderUnavailable
			s.history("attempt.failed", fmt.Sprintf("%s did not take attempt %s (try %d of %d); giving it up",
				a.Provider, a.ID, a.InitiateTries, s.policy.MaxInitiateTries))
			s.fallBack()
		}

	default:
		// A timeout is not a failure. Only the provider knows.
		a.State = AttemptUnknown
		s.history("attempt.unknown", fmt.Sprintf("no answer from %s for attempt %s; asking for the status", a.Provider, a.ID))
		s.schedule(s.at.Add(s.statusWait(a, e.Jitter)))
	}
}

func (s *step) statusAnswered(e Event) {
	a := s.attempt(e.AttemptID)
	if a == nil || s.p.State != PaymentProcessing || !a.State.Live() {
		return
	}
	switch e.Status {
	case StatusSucceeded:
		s.verdict = Applied
		if e.ProviderRef != "" {
			a.ProviderRef = e.ProviderRef
		}
		s.succeed(a, "status query")

	case StatusFailed:
		s.verdict = Applied
		if e.ProviderRef != "" {
			a.ProviderRef = e.ProviderRef
		}
		s.failAttempt(a, orDefault(e.Code, CodeFailed), "status query")

	case StatusPending:
		s.verdict = Applied
		if a.State != AttemptAccepted {
			// The provider knows the attempt, so it took it. From now
			// on "not found" cannot mean "never arrived".
			a.State = AttemptAccepted
			a.UpdatedAt = s.at
			if e.ProviderRef != "" {
				a.ProviderRef = e.ProviderRef
			}
			s.history("attempt.accepted", fmt.Sprintf("status query: %s has attempt %s", a.Provider, a.ID))
		}
		a.StatusTries++
		s.schedule(s.at.Add(s.policy.StatusAfter))

	case StatusNotFound:
		switch a.State {
		case AttemptUnknown:
			s.verdict = Applied
			if believable := s.unknownSince(a).Add(s.policy.NotFoundAfter); s.at.Before(believable) {
				// Too early. The request may still be in a queue or on
				// its way, and a provider that takes it a moment from
				// now would be paid next to the one tried after it. Ask
				// again; the answer counts from the minimum time on.
				a.StatusTries++
				s.history("attempt.status_not_found", fmt.Sprintf(
					"status query: %s does not know attempt %s; the request may still be on its way, so this is believed only from %s on",
					a.Provider, a.ID, believable.UTC().Format(time.RFC3339)))
				s.schedule(minTime(s.at.Add(s.statusWait(a, e.Jitter)), believable))
				return
			}
			// The provider never took it. Trying another one is safe.
			s.failAttempt(a, CodeNotFoundAtProvider, "status query")
		case AttemptAccepted:
			// It was accepted and is now unknown to the provider. That
			// is no proof of failure: keep waiting; the deadline decides.
			s.verdict = Applied
			a.StatusTries++
			if a.StatusTries == 1 {
				s.history("attempt.status_not_found", fmt.Sprintf(
					"status query: %s does not know attempt %s, which it accepted; waiting", a.Provider, a.ID))
			}
			s.schedule(s.at.Add(s.policy.StatusAfter))
		default:
			// INITIATING: the call is still to be made; nothing to learn.
		}

	default:
		// The question got no answer. Ask again.
		if a.State == AttemptInitiating {
			return
		}
		s.verdict = Applied
		a.StatusTries++
		s.schedule(s.at.Add(s.statusWait(a, e.Jitter)))
	}
}

func (s *step) providerEvent(e Event) {
	if s.p.State == "" || (e.Status != StatusPending && e.Status != StatusSucceeded && e.Status != StatusFailed) {
		return
	}
	s.verdict = Applied
	what := fmt.Sprintf("event %s: %s says %s for attempt %s, %s %s",
		e.EventID, e.Provider, e.Status, e.AttemptID, FormatMinor(e.AmountMinor), e.Currency)

	// An attempt id under another provider's name is not that attempt.
	a := s.attempt(e.AttemptID)
	if a != nil && a.Provider != e.Provider {
		a = nil
	}

	if e.Status == StatusPending {
		s.history("provider_event.pending", what)
		if a != nil && s.p.State == PaymentProcessing && (a.State == AttemptInitiating || a.State == AttemptUnknown) {
			// The provider knows the attempt, so it took it, as a
			// pending status answer would show. From now on "not found"
			// cannot mean "never arrived", and an answer to Initiate
			// that comes after this is not needed.
			a.State = AttemptAccepted
			a.UpdatedAt = s.at
			if e.ProviderRef != "" {
				a.ProviderRef = e.ProviderRef
			}
			s.history("attempt.accepted", fmt.Sprintf("event %s: %s has attempt %s", e.EventID, a.Provider, a.ID))
			s.schedule(s.at.Add(s.policy.StatusAfter))
		}
		return
	}

	amountMatches := e.AmountMinor == s.p.AmountMinor && e.Currency == s.p.Currency
	agrees := a != nil &&
		((e.Status == StatusFailed && a.State == AttemptFailed) ||
			(e.Status == StatusSucceeded && a.State == AttemptSucceeded && amountMatches))

	if s.p.State.Final() {
		switch {
		case a != nil && a.State.Live():
			// Only a payment in review can still have a live attempt.
			// The attempt takes the provider's word; the payment and
			// the ledger stay as they are, for a person to decide.
			s.setAttemptOutcome(a, e)
			if e.Status == StatusSucceeded && !amountMatches {
				s.contradiction(fmt.Sprintf("%s; the payment is for %s %s and is %s, nothing moves",
					what, FormatMinor(s.p.AmountMinor), s.p.Currency, s.p.State))
				return
			}
			s.history("provider_event."+lower(e.Status), what+"; the payment is "+string(s.p.State)+", nothing moves")
		case agrees:
			s.history("provider_event."+lower(e.Status), what+"; already known")
		default:
			s.contradiction(what + "; the payment is " + string(s.p.State) + ", nothing is reversed")
		}
		return
	}

	if a == nil || !a.State.Live() {
		if agrees {
			s.history("provider_event."+lower(e.Status), what+"; already known")
			return
		}
		if e.Status == StatusSucceeded {
			// Money may have moved for an attempt the core does not
			// count on. Nothing is settled; a person decides.
			s.contradiction(what + "; this is not the payment's live attempt")
			s.review("a provider reported success for an attempt that is not the payment's live attempt", e.Provider)
			return
		}
		s.contradiction(what + "; this is not the payment's live attempt")
		return
	}

	// The payment is PROCESSING and the event is about its live attempt.
	if e.Status == StatusFailed {
		if e.ProviderRef != "" {
			a.ProviderRef = e.ProviderRef
		}
		s.failAttempt(a, orDefault(e.Code, CodeFailed), "event "+e.EventID)
		return
	}
	if !amountMatches {
		s.setAttemptOutcome(a, e)
		s.contradiction(fmt.Sprintf("%s; the payment is for %s %s", what, FormatMinor(s.p.AmountMinor), s.p.Currency))
		s.review("the provider's amount or currency differs from the payment's; nothing is settled", a.Provider)
		return
	}
	if e.ProviderRef != "" {
		a.ProviderRef = e.ProviderRef
	}
	s.succeed(a, "event "+e.EventID)
}

func (s *step) deadlinePassed() {
	if s.p.State.Final() || s.p.State == "" || s.at.Before(s.p.Deadline) {
		return
	}
	s.verdict = Applied
	provider, detail := "", "the deadline passed with no attempt in flight"
	if live := s.live(); live != nil {
		provider = live.Provider
		detail = fmt.Sprintf("the deadline passed while attempt %s at %s was %s", live.ID, live.Provider, live.State)
	}
	if s.p.Direction == Withdrawal {
		detail += "; the held funds stay held"
	}
	s.review(detail, provider)
}

// --- moves -------------------------------------------------------------------

// succeed settles the payment for a live attempt.
func (s *step) succeed(a *Attempt, source string) {
	a.State = AttemptSucceeded
	a.UpdatedAt = s.at
	s.history("attempt.succeeded", fmt.Sprintf("%s: attempt %s at %s succeeded", source, a.ID, a.Provider))
	kind := EffectSettleDeposit
	if s.p.Direction == Withdrawal {
		kind = EffectSettleWithdrawal
	}
	s.effect(Effect{Kind: kind, Provider: a.Provider})
	s.p.State = PaymentCompleted
	s.p.NextActionAt = time.Time{}
	s.history(TypeCompleted, fmt.Sprintf("%s %s settled through %s", FormatMinor(s.p.AmountMinor), s.p.Currency, a.Provider))
	s.emit(TypeCompleted, a.Provider)
}

// failAttempt marks a live attempt as failed for good and looks for the
// next provider.
func (s *step) failAttempt(a *Attempt, code, source string) {
	a.State = AttemptFailed
	a.FailureCode = code
	a.UpdatedAt = s.at
	s.history("attempt.failed", fmt.Sprintf("%s: attempt %s at %s failed (%s)", source, a.ID, a.Provider, code))
	s.fallBack()
}

// fallBack asks for the next provider. The caller answers in the same
// transaction; the schedule is there in case it cannot.
func (s *step) fallBack() {
	s.effect(Effect{Kind: EffectChooseRoute})
	s.schedule(s.at)
}

// fail ends the payment as FAILED and gives a withdrawal's funds back.
func (s *step) fail(code, provider string) {
	s.p.State = PaymentFailed
	s.p.FailureCode = code
	s.p.NextActionAt = time.Time{}
	if s.p.Direction == Withdrawal {
		s.effect(Effect{Kind: EffectReleaseHold})
	}
	s.history(TypeFailed, "failure code "+code)
	s.emit(TypeFailed, provider)
}

// review ends the payment as NEEDS_REVIEW. No money moves: held funds stay
// held, and nothing is settled.
func (s *step) review(detail, provider string) {
	s.p.State = PaymentNeedsReview
	s.p.NextActionAt = time.Time{}
	s.history(TypeNeedsReview, detail)
	s.emit(TypeNeedsReview, provider)
}

// setAttemptOutcome writes a provider's final word onto a live attempt
// without touching the payment.
func (s *step) setAttemptOutcome(a *Attempt, e Event) {
	a.State = AttemptSucceeded
	if e.Status == StatusFailed {
		a.State = AttemptFailed
		a.FailureCode = orDefault(e.Code, CodeFailed)
	}
	if e.ProviderRef != "" {
		a.ProviderRef = e.ProviderRef
	}
	a.UpdatedAt = s.at
}

func (s *step) contradiction(detail string) {
	s.verdict = Contradiction
	s.history("provider_event.contradiction", detail)
}

// unknownSince is when an attempt became UNKNOWN, which is when the last
// Initiate call for it ended. While an attempt is UNKNOWN only its count
// of status questions is written, never its time, so UpdatedAt is that
// moment.
func (s *step) unknownSince(a *Attempt) time.Time { return a.UpdatedAt }

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// statusWait is the wait before the next status question for an attempt
// whose outcome is unknown.
func (s *step) statusWait(a *Attempt, jitter float64) time.Duration {
	return backoff(s.policy.UnknownRetry, max(s.policy.StatusAfter, s.policy.UnknownRetry), a.StatusTries+1, jitter)
}

// --- building blocks ---------------------------------------------------------

func (s *step) effect(e Effect) { s.effects = append(s.effects, e) }

func (s *step) history(typ, detail string) {
	s.p.HistorySeq++
	s.effect(Effect{Kind: EffectRecordHistory, History: HistoryEntry{
		Seq: s.p.HistorySeq, At: s.at, Type: typ, Detail: detail,
	}})
}

func (s *step) emit(eventType, provider string) {
	s.p.EventSeq++
	s.effect(Effect{Kind: EffectEmitPaymentEvent, EventType: eventType, Sequence: s.p.EventSeq, Provider: provider})
}

// schedule sets the next action time, never later than the deadline: at
// the deadline the payment has to be looked at in any case.
func (s *step) schedule(at time.Time) {
	if at.After(s.p.Deadline) {
		at = s.p.Deadline
	}
	s.p.NextActionAt = at
	s.effect(Effect{Kind: EffectSchedule, At: at})
}

func (s *step) attempt(id string) *Attempt {
	for i := range s.attempts {
		if s.attempts[i].ID == id {
			return &s.attempts[i]
		}
	}
	return nil
}

func (s *step) live() *Attempt {
	for i := range s.attempts {
		if s.attempts[i].State.Live() {
			return &s.attempts[i]
		}
	}
	return nil
}

// LiveAttempt returns the attempt that is still in flight, if there is one.
func LiveAttempt(attempts []Attempt) (Attempt, bool) {
	for _, a := range attempts {
		if a.State.Live() {
			return a, true
		}
	}
	return Attempt{}, false
}

func orDefault(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

func lower(s ProviderStatus) string {
	if s == StatusSucceeded {
		return "succeeded"
	}
	return "failed"
}
