package kafkain

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// The rules below are those of api/events/provider-event.v1.schema.json,
// written out by hand: the service binary carries no schema library, and
// the tests hold this code against the schema and its example files.

var (
	providerPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
	integerPattern  = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)
)

// parse reads one record of the provider events topic. The reason is
// empty if the record is a valid event; otherwise it says in a few words
// why not, without repeating anything from the record: the reason goes
// into a header and into the log.
//
// Fields the schema does not know are ignored, so the producer can add
// one without breaking this consumer.
func parse(value []byte) (event app.ProviderEvent, reason string) {
	if len(value) == 0 {
		return event, "the record has no value"
	}
	if !utf8.Valid(value) {
		return event, "the value is not valid UTF-8"
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(value, &fields); err != nil || fields == nil {
		return event, "the value is not a JSON object"
	}
	for _, name := range []string{
		"event_id", "schema_version", "provider", "attempt_id", "payment_id",
		"status", "amount_minor", "currency", "occurred_at", "received_at",
	} {
		if _, ok := fields[name]; !ok {
			return event, name + " is required"
		}
	}

	// text reads a string field. ok is false, and reason set, if the field
	// is there but is not a string or is longer than limit.
	text := func(name string, minLen, maxLen int) (s string, ok bool) {
		raw, present := fields[name]
		if !present {
			return "", true
		}
		if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
			reason = name + " must be a string"
			return "", false
		}
		if strings.ContainsRune(s, 0) {
			reason = name + " contains the character U+0000"
			return "", false
		}
		if n := utf8.RuneCountInString(s); n < minLen || n > maxLen {
			reason = name + " must have " + strconv.Itoa(minLen) + " to " + strconv.Itoa(maxLen) + " characters"
			return "", false
		}
		return s, true
	}
	const noLimit = 1 << 20
	var ok bool

	if event.EventID, ok = text("event_id", 3, 200); !ok {
		return event, reason
	}
	if !bytes.Equal(bytes.TrimSpace(fields["schema_version"]), []byte("1")) {
		return event, "schema_version must be 1"
	}
	if event.Provider, ok = text("provider", 0, noLimit); !ok {
		return event, reason
	}
	if !providerPattern.MatchString(event.Provider) {
		return event, "provider is not a provider name"
	}
	if event.AttemptID, ok = text("attempt_id", 0, noLimit); !ok {
		return event, reason
	}
	if _, isUUID := domain.NormaliseUUID(event.AttemptID); !isUUID {
		return event, "attempt_id is not a UUID"
	}
	if event.PaymentID, ok = text("payment_id", 0, noLimit); !ok {
		return event, reason
	}
	if _, isUUID := domain.NormaliseUUID(event.PaymentID); !isUUID {
		return event, "payment_id is not a UUID"
	}
	if event.ProviderRef, ok = text("provider_ref", 0, 128); !ok {
		return event, reason
	}
	if event.Status, ok = text("status", 0, noLimit); !ok {
		return event, "status must be PENDING, SUCCEEDED or FAILED"
	}
	switch event.Status {
	case "PENDING", "SUCCEEDED", "FAILED":
	default:
		return event, "status must be PENDING, SUCCEEDED or FAILED"
	}
	if event.FailureCode, ok = text("failure_code", 0, 64); !ok {
		return event, reason
	}

	// The amount is read from its digits. A float would round a large
	// amount, and the contract says the producer writes a plain integer.
	amount := bytes.TrimSpace(fields["amount_minor"])
	if !integerPattern.Match(amount) {
		return event, "amount_minor must be an integer without fraction or exponent"
	}
	var err error
	if event.AmountMinor, err = strconv.ParseInt(string(amount), 10, 64); err != nil || event.AmountMinor < 1 {
		return event, "amount_minor must be between 1 and the largest 64-bit integer"
	}

	if event.Currency, ok = text("currency", 0, noLimit); !ok {
		return event, reason
	}
	if !currencyPattern.MatchString(event.Currency) {
		return event, "currency must be three upper-case letters"
	}
	for _, name := range []string{"occurred_at", "received_at"} {
		at, ok := text(name, 0, noLimit)
		if !ok {
			return event, reason
		}
		if _, err := time.Parse(time.RFC3339Nano, at); err != nil {
			return event, name + " must be a time in the form of RFC 3339"
		}
	}
	return event, ""
}
