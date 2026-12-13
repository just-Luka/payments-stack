package kafkain

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/just-Luka/payments-stack/internal/testkit/schemacheck"
	"github.com/just-Luka/payments-stack/payd/internal/app"
)

// The event contract lives at the repository root.
const (
	schemaFile  = "../../../../api/events/provider-event.v1.schema.json"
	exampleGlob = "../../../../api/events/examples/provider-event.*.json"
)

// The example files are the contract both services test against. A file
// with "invalid" in its name must be refused, every other one accepted.
func TestTheExampleFilesPassOrFailAsTheirNamesSay(t *testing.T) {
	files, err := filepath.Glob(exampleGlob)
	if err != nil || len(files) < 4 {
		t.Fatalf("example files: %v, %v", files, err)
	}
	sawInvalid := false
	for _, file := range files {
		value, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		event, reason := parse(value)
		if strings.Contains(filepath.Base(file), ".invalid-") {
			sawInvalid = true
			if reason == "" {
				t.Errorf("%s was accepted", file)
			}
			continue
		}
		if reason != "" {
			t.Errorf("%s was refused: %s", file, reason)
		}
		if event.EventID == "" || event.PaymentID == "" || event.AttemptID == "" || event.AmountMinor == 0 {
			t.Errorf("%s: fields were not read: %+v", file, event)
		}
	}
	if !sawInvalid {
		t.Error("no invalid example was found")
	}
}

func TestParseReadsEveryField(t *testing.T) {
	value, err := os.ReadFile("../../../../api/events/examples/provider-event.failed.json")
	if err != nil {
		t.Fatal(err)
	}
	event, reason := parse(value)
	if reason != "" {
		t.Fatal(reason)
	}
	if event.Provider == "" || event.Status != "FAILED" || event.FailureCode == "" || event.Currency == "" || event.ProviderRef == "" {
		t.Errorf("%+v", event)
	}
}

const validEvent = `{
  "event_id": "alpha:evt_1", "schema_version": 1, "provider": "alpha",
  "attempt_id": "a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03", "payment_id": "d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33",
  "provider_ref": "ch_1", "status": "SUCCEEDED", "amount_minor": 5000, "currency": "EUR",
  "occurred_at": "2026-12-03T14:05:30Z", "received_at": "2026-12-03T14:05:30.210Z"
}`

// Each change makes the event invalid by the schema, and the consumer
// must agree: such a record goes to the dead-letter topic.
func TestParseAgreesWithTheSchema(t *testing.T) {
	schema, err := os.ReadFile(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := schemacheck.Validate(schema, []byte(validEvent)); err != nil {
		t.Fatalf("the base event is not valid: %v", err)
	}
	if _, reason := parse([]byte(validEvent)); reason != "" {
		t.Fatalf("the base event was refused: %s", reason)
	}

	replace := func(old, replacement string) string {
		if !strings.Contains(validEvent, old) {
			t.Fatalf("the base event has no %q", old)
		}
		return strings.Replace(validEvent, old, replacement, 1)
	}
	invalid := map[string]string{
		"no event_id":                     replace(`"event_id": "alpha:evt_1", `, ``),
		"event_id too short":              replace(`"alpha:evt_1"`, `"ab"`),
		"event_id too long":               replace(`"alpha:evt_1"`, `"`+strings.Repeat("x", 201)+`"`),
		"event_id not a string":           replace(`"alpha:evt_1"`, `17`),
		"no schema_version":               replace(`"schema_version": 1, `, ``),
		"schema_version 2":                replace(`"schema_version": 1`, `"schema_version": 2`),
		"schema_version as text":          replace(`"schema_version": 1`, `"schema_version": "1"`),
		"provider in upper case":          replace(`"provider": "alpha"`, `"provider": "Alpha"`),
		"provider not a string":           replace(`"provider": "alpha"`, `"provider": null`),
		"attempt_id not a UUID":           replace(`"a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03"`, `"attempt-1"`),
		"no payment_id":                   replace(`"payment_id": "d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33",`, ``),
		"payment_id not a UUID":           replace(`"d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33"`, `"d5e7f9a1"`),
		"provider_ref too long":           replace(`"ch_1"`, `"`+strings.Repeat("r", 129)+`"`),
		"provider_ref not a string":       replace(`"ch_1"`, `{}`),
		"status unknown":                  replace(`"SUCCEEDED"`, `"REFUNDED"`),
		"status in lower case":            replace(`"SUCCEEDED"`, `"succeeded"`),
		"failure_code too long":           replace(`"status": "SUCCEEDED"`, `"status": "FAILED", "failure_code": "`+strings.Repeat("c", 65)+`"`),
		"amount zero":                     replace(`5000`, `0`),
		"amount negative":                 replace(`5000`, `-5`),
		"amount with a fraction":          replace(`5000`, `50.5`),
		"amount as text":                  replace(`5000`, `"5000"`),
		"amount missing":                  replace(`"amount_minor": 5000, `, ``),
		"currency in lower case":          replace(`"EUR"`, `"eur"`),
		"currency of four letters":        replace(`"EUR"`, `"EURO"`),
		"occurred_at not a time":          replace(`"2026-12-03T14:05:30Z"`, `"yesterday"`),
		"received_at missing":             replace(`, "received_at": "2026-12-03T14:05:30.210Z"`, ``),
		"an array":                        `[` + validEvent + `]`,
		"a string":                        `"event"`,
		"null":                            `null`,
		"two values":                      validEvent + validEvent,
		"cut off":                         validEvent[:len(validEvent)/2],
		"not JSON at all":                 `payment succeeded`,
		"a NUL character inside a string": replace(`"ch_1"`, `"ch\u00001"`),
	}
	for name, doc := range invalid {
		_, reason := parse([]byte(doc))
		if reason == "" {
			t.Errorf("%s: the consumer accepted it", name)
		}
		if strings.Contains(reason, "ch_") || strings.Contains(reason, "alpha:evt") || len(reason) > 120 {
			t.Errorf("%s: the reason repeats the record or is too long: %q", name, reason)
		}
		// Whatever the schema refuses, the consumer refuses. The consumer
		// is stricter in the cases the schema's keywords cannot express.
		schemaErr := schemacheck.Validate(schema, []byte(doc))
		stricter := name == "a NUL character inside a string"
		if schemaErr == nil && !stricter {
			t.Errorf("%s: the schema accepts it, so the test case is wrong", name)
		}
	}

	// And what the schema accepts, the consumer accepts.
	valid := map[string]string{
		"an unknown field":       replace(`"currency": "EUR"`, `"currency": "EUR", "later": {"a": [1, 2]}`),
		"no provider_ref":        replace(`"provider_ref": "ch_1", `, ``),
		"an empty provider_ref":  replace(`"ch_1"`, `""`),
		"upper-case UUIDs":       replace(`"a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03"`, `"A2C4E6F8-1B3D-4F5A-8C7E-9D0B1A2C3E03"`),
		"a time with an offset":  replace(`"2026-12-03T14:05:30Z"`, `"2026-12-03T15:05:30+01:00"`),
		"the largest amount":     replace(`5000`, `9223372036854775807`),
		"a failure with a code":  replace(`"status": "SUCCEEDED"`, `"status": "FAILED", "failure_code": "insufficient_funds"`),
		"pending":                replace(`"SUCCEEDED"`, `"PENDING"`),
		"event_id of 200 runes":  replace(`"alpha:evt_1"`, `"`+strings.Repeat("é", 200)+`"`),
		"space around the value": "  \n" + validEvent + "\n ",
	}
	for name, doc := range valid {
		if err := schemacheck.Validate(schema, []byte(doc)); err != nil {
			t.Errorf("%s: the schema refuses it, so the test case is wrong: %v", name, err)
		}
		if _, reason := parse([]byte(doc)); reason != "" {
			t.Errorf("%s: the consumer refused it: %s", name, reason)
		}
	}
}

func TestParseRefusesWhatIsNotText(t *testing.T) {
	for name, value := range map[string][]byte{
		"nothing":       nil,
		"empty":         {},
		"broken UTF-8":  []byte(strings.Replace(validEvent, "ch_1", "ch_\xff", 1)),
		"amount beyond": []byte(strings.Replace(validEvent, "5000", "9223372036854775808", 1)),
	} {
		if _, reason := parse(value); reason == "" {
			t.Errorf("%s: accepted", name)
		}
	}
}

// The amount must arrive exactly: a float would turn this one into
// 9007199254740992.
func TestParseKeepsLargeAmountsExact(t *testing.T) {
	event, reason := parse([]byte(strings.Replace(validEvent, "5000", "9007199254740993", 1)))
	if reason != "" || event.AmountMinor != 9007199254740993 {
		t.Fatalf("amount = %d, reason %q", event.AmountMinor, reason)
	}
	want := app.ProviderEvent{
		EventID: "alpha:evt_1", Provider: "alpha", AttemptID: "a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03",
		PaymentID: "d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33", ProviderRef: "ch_1", Status: "SUCCEEDED",
		AmountMinor: 9007199254740993, Currency: "EUR",
	}
	if event != want {
		t.Errorf("got %+v", event)
	}
}
