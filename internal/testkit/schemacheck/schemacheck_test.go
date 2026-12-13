package schemacheck_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/just-Luka/payments-stack/internal/testkit/schemacheck"
)

// The event contract lives at the repository root.
const eventsDir = "../../../api/events"

func read(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(eventsDir, name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestContractExamples(t *testing.T) {
	tests := []struct {
		schema  string
		file    string
		wantErr string // empty means valid
	}{
		{"provider-event.v1.schema.json", "examples/provider-event.succeeded.json", ""},
		{"provider-event.v1.schema.json", "examples/provider-event.failed.json", ""},
		{"provider-event.v1.schema.json", "examples/provider-event.unknown-field.json", ""},
		{"provider-event.v1.schema.json", "examples/provider-event.invalid-missing-payment.json", `required property "payment_id" is missing`},
		{"payment-event.v1.schema.json", "examples/payment-event.completed.json", ""},
	}
	for _, tt := range tests {
		t.Run(tt.file, func(t *testing.T) {
			err := schemacheck.Validate(read(t, tt.schema), read(t, tt.file))
			switch {
			case tt.wantErr == "" && err != nil:
				t.Errorf("Validate() = %v, want nil", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Errorf("Validate() = %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestViolationsAreFound(t *testing.T) {
	schema := read(t, "provider-event.v1.schema.json")
	valid := string(read(t, "examples/provider-event.failed.json"))

	tests := []struct {
		name      string
		old, with string
		wantErr   string
	}{
		{"event id too short", `"bravo:8841207"`, `"b:"`, "$.event_id: must have at least 3 characters"},
		{"event id too long", `"bravo:8841207"`, `"bravo:` + strings.Repeat("9", 200) + `"`, "$.event_id: must have at most 200 characters"},
		{"wrong schema version", `"schema_version": 1`, `"schema_version": 2`, "$.schema_version: must be 1"},
		{"schema version as text", `"schema_version": 1`, `"schema_version": "1"`, "$.schema_version: must be 1"},
		{"provider in upper case", `"provider": "bravo"`, `"provider": "Bravo"`, "$.provider: must match"},
		{"attempt id is not a UUID", `"7f1d2a90-0c55-4e0b-b6a8-9c1e4d2f6b02"`, `"7"`, "$.attempt_id: must be a UUID"},
		{"payment id is a number", `"c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22"`, `7`, "$.payment_id: must be of type string"},
		{"unknown status", `"FAILED"`, `"REFUNDED"`, "$.status: must be one of"},
		{"amount as a float", `"amount_minor": 120000`, `"amount_minor": 1200.5`, "$.amount_minor: must be of type integer"},
		{"amount with an exponent", `"amount_minor": 120000`, `"amount_minor": 12e4`, "$.amount_minor: must be of type integer"},
		{"amount as a string", `"amount_minor": 120000`, `"amount_minor": "120000"`, "$.amount_minor: must be of type integer"},
		{"amount zero", `"amount_minor": 120000`, `"amount_minor": 0`, "$.amount_minor: must be at least 1"},
		{"currency in lower case", `"USD"`, `"usd"`, "$.currency: must match"},
		{"time without a zone", `"2026-12-02T10:40:00Z"`, `"2026-12-02T10:40:00"`, "$.occurred_at: must be an RFC 3339 date-time"},
		{"received_at missing", `"received_at": "2026-12-02T10:40:00.095Z"`, `"x": 1`, `required property "received_at" is missing`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := strings.Replace(valid, tt.old, tt.with, 1)
			if doc == valid {
				t.Fatal("the test did not change the document")
			}
			err := schemacheck.Validate(schema, []byte(doc))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Validate() = %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestTheLargestAmountOfAPaymentEvent(t *testing.T) {
	schema := read(t, "payment-event.v1.schema.json")
	valid := string(read(t, "examples/payment-event.completed.json"))
	const amount = `"amount_minor": 25000`

	largest := strings.Replace(valid, amount, `"amount_minor": 1000000000000000`, 1)
	if err := schemacheck.Validate(schema, []byte(largest)); err != nil {
		t.Errorf("the largest amount: Validate() = %v, want nil", err)
	}
	tooLarge := strings.Replace(valid, amount, `"amount_minor": 1000000000000001`, 1)
	const want = "$.amount_minor: must be at most 1000000000000000"
	if err := schemacheck.Validate(schema, []byte(tooLarge)); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("one above the largest amount: Validate() = %v, want an error containing %q", err, want)
	}
}

func TestUnknownSchemaKeywordIsAnError(t *testing.T) {
	err := schemacheck.Validate([]byte(`{"type": "object", "maxProperties": 1}`), []byte(`{}`))
	if err == nil || !strings.Contains(err.Error(), "maxProperties") {
		t.Errorf("Validate() = %v, want an error naming the keyword", err)
	}
}

func TestUnknownKeywordInsideAPropertyIsAnError(t *testing.T) {
	schema := []byte(`{"type": "object", "properties": {"a": {"type": "string", "contentEncoding": "base64"}}}`)
	err := schemacheck.Validate(schema, []byte(`{"a": "x"}`))
	if err == nil || !strings.Contains(err.Error(), "contentEncoding") {
		t.Errorf("Validate() = %v, want an error naming the keyword", err)
	}
}

func TestDataAfterTheDocumentIsAnError(t *testing.T) {
	err := schemacheck.Validate([]byte(`{"type": "object"}`), []byte(`{} {}`))
	if err == nil {
		t.Error("Validate() = nil, want an error")
	}
}
