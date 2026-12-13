// Package provider defines what the gateway needs from a payment provider,
// in the gateway's own words. One sub-package per provider turns these
// words into the provider's protocol and back.
package provider

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// Provider is one payment provider.
type Provider interface {
	// Name is the provider's name in requests, webhook paths and events.
	Name() string

	// Initiate starts a payment. The attempt id is the idempotency key:
	// the same attempt sent twice starts one payment.
	//
	// The error tells the two cases apart that the payments core must
	// never mix up. ErrNotTaken: the provider did not get the request.
	// Any other error: it may have, and the outcome is unknown.
	Initiate(ctx context.Context, req InitiateRequest) (InitiateResult, error)

	// Status asks what happened to an attempt. Errors as for Initiate.
	Status(ctx context.Context, attemptID string) (StatusResult, error)

	// ParseWebhook checks the signature of a webhook and then reads it.
	// It returns ErrBadSignature if the signature is wrong, missing or
	// older than SignatureTolerance, and ErrInvalidWebhook if the signed
	// body cannot be understood. now is the gateway's clock.
	ParseWebhook(header http.Header, body []byte, now time.Time) (Event, error)
}

// Direction of the money.
type Direction int

// A deposit comes in, a withdrawal goes out.
const (
	Deposit Direction = iota + 1
	Withdrawal
)

// Method is how the payer pays.
type Method int

// The payment methods of the gateway's API.
const (
	Card Method = iota + 1
	BankTransfer
	EWallet
)

// InitiateRequest is a valid request to start a payment.
type InitiateRequest struct {
	AttemptID       string
	PaymentID       string
	Direction       Direction
	AmountMinor     int64
	Currency        string
	Method          Method
	InstrumentToken string
}

// InitiateResult is the provider's answer to a start request.
type InitiateResult struct {
	// Accepted: the provider took the payment; the outcome comes later.
	// Otherwise the provider declined it, which is final for the attempt.
	Accepted    bool
	ProviderRef string
	// DeclineCode is one of the Code constants.
	DeclineCode string
	// RetryableElsewhere says whether another provider may still succeed.
	RetryableElsewhere bool
}

// AttemptStatus is the state of an attempt at a provider.
type AttemptStatus int

// NotFound means the provider has never seen the attempt id.
const (
	NotFound AttemptStatus = iota + 1
	Pending
	Succeeded
	Failed
)

// String returns the status as events spell it.
func (s AttemptStatus) String() string {
	switch s {
	case NotFound:
		return "NOT_FOUND"
	case Pending:
		return "PENDING"
	case Succeeded:
		return "SUCCEEDED"
	case Failed:
		return "FAILED"
	}
	return "UNSPECIFIED"
}

// StatusResult is the provider's answer to a status query.
type StatusResult struct {
	Status      AttemptStatus
	ProviderRef string
	// FailureCode is one of the Code constants. Set when failed.
	FailureCode string
}

// Event is a verified webhook in the gateway's words.
type Event struct {
	// ID is the provider's own event id. A redelivery has the same id.
	ID          string
	AttemptID   string
	PaymentID   string
	ProviderRef string
	// Status is Pending, Succeeded or Failed.
	Status AttemptStatus
	// FailureCode is one of the Code constants. Set when failed.
	FailureCode string
	AmountMinor int64
	Currency    string
	// OccurredAt is when the provider says it happened.
	OccurredAt time.Time
}

// Normalised reasons for a decline or a failure. A provider's own codes
// never leave its package.
const (
	CodeInsufficientFunds     = "insufficient_funds"
	CodeDeclined              = "declined"
	CodeInvalidInstrument     = "invalid_instrument"
	CodeUnsupportedInstrument = "unsupported_instrument"
	CodeUnsupportedCurrency   = "unsupported_currency"
	CodeProviderError         = "provider_error"
	// CodeUnknown stands for a provider code the gateway does not know.
	CodeUnknown = "unknown"
)

// RetryableElsewhere reports whether a decline with this code leaves a
// chance that another provider succeeds. Only a refusal that is about the
// provider qualifies. When the payment itself was refused, or the reason
// is not known, the answer is no: sending a refused payment on to the next
// provider is not this gateway's call.
func RetryableElsewhere(code string) bool {
	return code == CodeUnsupportedInstrument || code == CodeUnsupportedCurrency
}

// The outcomes of a call that got no usable answer.
var (
	// ErrNotTaken: the request did not reach the provider, or the provider
	// said it did not process it. Safe to retry or to use another provider.
	ErrNotTaken = errors.New("the provider did not take the request")
	// ErrUnknown: the request may have reached the provider. Nothing is
	// known about the outcome.
	ErrUnknown = errors.New("the outcome at the provider is unknown")
)

// Why a webhook is refused.
var (
	ErrBadSignature   = errors.New("webhook signature is wrong, missing or stale")
	ErrInvalidWebhook = errors.New("webhook body cannot be understood")
)

// SignatureTolerance is how far the timestamp of a webhook signature may
// be from the gateway's clock, in either direction. An older webhook is a
// replay; a newer one comes from a clock that cannot be trusted.
const SignatureTolerance = 5 * time.Minute

// Fresh reports whether a signature timestamp (Unix seconds) is within
// the tolerance at now.
func Fresh(unix int64, now time.Time) bool {
	age := now.Sub(time.Unix(unix, 0))
	return age <= SignatureTolerance && age >= -SignatureTolerance
}

var (
	uuidPattern     = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

// NormaliseUUID returns the lower-case form of a UUID, and false if id is
// not one. Ids are compared as text everywhere, the provider's idempotency
// check included, so one id must have one spelling.
func NormaliseUUID(id string) (string, bool) {
	id = strings.ToLower(id)
	return id, uuidPattern.MatchString(id)
}

// IsCurrency reports whether s is three upper-case letters.
func IsCurrency(s string) bool { return currencyPattern.MatchString(s) }

// Limits of the event schema.
const (
	maxEventIDLength     = 200
	maxProviderRefLength = 128
	maxFailureCodeLength = 64
)

// Validate checks an event against the rules of the event schema that a
// provider's data could break. An event that fails must not be published:
// the payments core could never process it.
func (e *Event) Validate(providerName string) error {
	fail := func(field, reason string) error {
		return fmt.Errorf("%w: %s %s", ErrInvalidWebhook, field, reason)
	}
	var ok bool
	switch {
	case e.ID == "" || len(providerName)+1+len(e.ID) > maxEventIDLength:
		return fail("event id", "is empty or too long")
	case strings.ContainsRune(e.ID, 0) || strings.ContainsRune(e.ProviderRef, 0):
		return fail("event id or provider reference", "contains a NUL character")
	case len(e.ProviderRef) > maxProviderRefLength:
		return fail("provider reference", "is too long")
	case e.Status != Pending && e.Status != Succeeded && e.Status != Failed:
		return fail("status", "is not pending, succeeded or failed")
	case len(e.FailureCode) > maxFailureCodeLength:
		return fail("failure code", "is too long")
	case e.AmountMinor < 1:
		return fail("amount", "is not positive")
	case !IsCurrency(e.Currency):
		return fail("currency", "is not three upper-case letters")
	case e.OccurredAt.IsZero():
		return fail("time of the event", "is missing")
	case e.OccurredAt.Year() < 1970 || e.OccurredAt.Year() > 9999:
		// A year of five digits cannot be written as RFC 3339, so the
		// reader of the event could not parse it. Seconds mistaken for
		// milliseconds give such a year.
		return fail("time of the event", "is not between 1970 and 9999")
	}
	if e.AttemptID, ok = NormaliseUUID(e.AttemptID); !ok {
		return fail("attempt id", "is not a UUID")
	}
	if e.PaymentID, ok = NormaliseUUID(e.PaymentID); !ok {
		return fail("payment id", "is not a UUID")
	}
	return nil
}
