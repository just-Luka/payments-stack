package domain

import (
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// Direction says which way the money moves.
type Direction string

// The two directions a payment can have.
const (
	Deposit    Direction = "DEPOSIT"
	Withdrawal Direction = "WITHDRAWAL"
)

// Valid reports whether d is one of the known directions.
func (d Direction) Valid() bool { return d == Deposit || d == Withdrawal }

// Method is how the client pays or is paid.
type Method string

// The payment methods the service accepts.
const (
	Card         Method = "CARD"
	BankTransfer Method = "BANK_TRANSFER"
	EWallet      Method = "EWALLET"
)

// Valid reports whether m is one of the known methods.
func (m Method) Valid() bool { return m == Card || m == BankTransfer || m == EWallet }

// PaymentState is where a payment stands.
type PaymentState string

// The states of a payment. The last three are final.
const (
	PaymentCreated     PaymentState = "CREATED"
	PaymentProcessing  PaymentState = "PROCESSING"
	PaymentCompleted   PaymentState = "COMPLETED"
	PaymentFailed      PaymentState = "FAILED"
	PaymentNeedsReview PaymentState = "NEEDS_REVIEW"
)

// Final reports whether the state never changes again.
func (s PaymentState) Final() bool {
	return s == PaymentCompleted || s == PaymentFailed || s == PaymentNeedsReview
}

// AttemptState is where one try at one provider stands.
type AttemptState string

// The states of an attempt. The first three are live: the provider may
// still move money for them.
const (
	AttemptInitiating AttemptState = "INITIATING"
	AttemptAccepted   AttemptState = "ACCEPTED"
	AttemptUnknown    AttemptState = "UNKNOWN"
	AttemptSucceeded  AttemptState = "SUCCEEDED"
	AttemptFailed     AttemptState = "FAILED"
)

// Live reports whether the provider may still move money for the attempt.
func (s AttemptState) Live() bool {
	return s == AttemptInitiating || s == AttemptAccepted || s == AttemptUnknown
}

// InstrumentToken is the opaque token of the payer's instrument. It is not
// a card number, but it is still not for logs: every way of printing it
// shows only its first characters.
type InstrumentToken string

// String masks the token.
func (t InstrumentToken) String() string {
	const shown = 4
	if len(t) <= shown {
		return "****"
	}
	return string(t[:shown]) + "****"
}

// GoString masks the token for the %#v verb.
func (t InstrumentToken) GoString() string { return t.String() }

// LogValue masks the token in structured logs.
func (t InstrumentToken) LogValue() slog.Value { return slog.StringValue(t.String()) }

// MarshalText masks the token wherever a value that holds it is encoded,
// for example a struct that is logged as JSON.
func (t InstrumentToken) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

// Reveal returns the whole token, for the one place that needs it: the
// call to the provider gateway.
func (t InstrumentToken) Reveal() string { return string(t) }

// Payment is one deposit or withdrawal.
type Payment struct {
	ID              string
	AccountID       string
	Direction       Direction
	AmountMinor     int64
	Currency        string
	Method          Method
	InstrumentToken InstrumentToken
	// State is empty until the payment is created.
	State PaymentState
	// FailureCode is set when State is FAILED.
	FailureCode string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	// Deadline is when a payment that is still not final goes to review.
	Deadline time.Time
	// NextActionAt is when the saga runner must look at the payment again.
	// It is zero exactly when the payment is final.
	NextActionAt time.Time
	// EventSeq is the sequence of the last payment event, HistorySeq of
	// the last history entry. They make both kinds of row idempotent.
	EventSeq   int64
	HistorySeq int64
}

// Attempt is one try to carry a payment out at one provider. Its ID is
// also the idempotency key the provider sees.
type Attempt struct {
	ID        string
	PaymentID string
	// Seq is the position among the payment's attempts, from 1.
	Seq           int
	Provider      string
	State         AttemptState
	RoutingReason string
	ProviderRef   string
	FailureCode   string
	// InitiateCalls counts Initiate calls that were sent. It is raised
	// before each call. InitiateTries counts the calls that came back as
	// "the provider did not take it". A gap between the two means one
	// call got no stored answer and may have reached the provider.
	InitiateCalls int
	InitiateTries int
	// StatusTries counts status queries that did not settle the attempt.
	StatusTries int
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// HistoryEntry is one line of a payment's history.
type HistoryEntry struct {
	Seq    int64
	At     time.Time
	Type   string
	Detail string
}

// Limits on the input, from the API contract.
const (
	maxAccountIDLength       = 64
	minInstrumentTokenLength = 8
	maxInstrumentTokenLength = 128
)

// MaxAmountMinor is the largest amount of one payment, in minor units.
// Balances are 64-bit integers: without a limit one payment could push a
// balance past the largest of them, and the transaction that books it
// would fail on every retry. The limit leaves room for about nine thousand
// payments of this size on one account.
const MaxAmountMinor int64 = 1_000_000_000_000_000

// ValidationError names the first field that broke a rule.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string { return e.Field + " " + e.Reason }

func invalid(field, reason string) error { return &ValidationError{Field: field, Reason: reason} }

// ValidateNew checks the fields a client sends when it creates a payment,
// in the order the contract lists them.
func (p Payment) ValidateNew() error {
	switch {
	case p.AccountID == "":
		return invalid("account_id", "is required")
	case !ValidAccountID(p.AccountID):
		return invalid("account_id", "must be 1 to 64 characters of A-Z, a-z, 0-9, _ and -")
	case p.Direction == "":
		return invalid("direction", "is required")
	case !p.Direction.Valid():
		return invalid("direction", "must be DEPOSIT or WITHDRAWAL")
	case p.AmountMinor <= 0:
		return invalid("amount_minor", "must be greater than 0")
	case p.AmountMinor > MaxAmountMinor:
		return invalid("amount_minor", fmt.Sprintf("must be at most %d", MaxAmountMinor))
	case p.Currency == "":
		return invalid("currency", "is required")
	case !ValidCurrency(p.Currency):
		return invalid("currency", "must be three upper-case letters")
	case p.Method == "":
		return invalid("method", "is required")
	case !p.Method.Valid():
		return invalid("method", "must be CARD, BANK_TRANSFER or EWALLET")
	case p.InstrumentToken == "":
		return invalid("instrument_token", "is required")
	case len(p.InstrumentToken) < minInstrumentTokenLength || len(p.InstrumentToken) > maxInstrumentTokenLength:
		return invalid("instrument_token", fmt.Sprintf("must be %d to %d characters",
			minInstrumentTokenLength, maxInstrumentTokenLength))
	case !visibleASCII(string(p.InstrumentToken)):
		// A token is an identifier, not text. Control characters and
		// spaces in it are a caller's mistake.
		return invalid("instrument_token", "must be visible ASCII characters")
	}
	return nil
}

// ValidAccountID reports whether s is 1 to 64 characters of [A-Za-z0-9_-].
func ValidAccountID(s string) bool {
	if s == "" || len(s) > maxAccountIDLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// ValidCurrency reports whether s is three upper-case ASCII letters.
func ValidCurrency(s string) bool {
	if len(s) != 3 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 'A' || s[i] > 'Z' {
			return false
		}
	}
	return true
}

// ValidProvider reports whether s can be a provider's name: a lower-case
// letter, then up to 31 of a-z, 0-9, _ and -.
func ValidProvider(s string) bool {
	if s == "" || len(s) > 32 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// ValidIdempotencyKey reports whether s is 1 to 128 visible ASCII characters.
func ValidIdempotencyKey(s string) bool {
	return s != "" && len(s) <= 128 && visibleASCII(s)
}

func visibleASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// NormaliseUUID returns s in the one spelling the service stores (lower
// case, with hyphens), and false if s is not a UUID.
func NormaliseUUID(s string) (string, bool) {
	if len(s) != 36 {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return "", false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
				return "", false
			}
		}
	}
	return strings.ToLower(s), true
}
