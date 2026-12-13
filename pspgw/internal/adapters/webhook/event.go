package webhook

import (
	"encoding/json"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
)

// schemaVersion is the version of provider-event.v1.schema.json.
const schemaVersion = 1

// receivedAtLayout writes the gateway's own clock with milliseconds.
const receivedAtLayout = "2006-01-02T15:04:05.000Z"

// event is the normalised provider event as it is published. The field
// order is the order of the schema.
type event struct {
	EventID       string `json:"event_id"`
	SchemaVersion int    `json:"schema_version"`
	Provider      string `json:"provider"`
	AttemptID     string `json:"attempt_id"`
	PaymentID     string `json:"payment_id"`
	ProviderRef   string `json:"provider_ref,omitempty"`
	Status        string `json:"status"`
	FailureCode   string `json:"failure_code,omitempty"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
	OccurredAt    string `json:"occurred_at"`
	ReceivedAt    string `json:"received_at"`
}

// EventID is the id under which a provider's event is published: the
// provider's name, a colon, and the provider's own event id. It has no
// part that the gateway makes up, so a redelivery has the same id.
func EventID(providerName, providerEventID string) string {
	return providerName + ":" + providerEventID
}

// Encode returns the Kafka key and value of a valid event. The key is the
// payment id, so all events of one payment go to one partition.
func Encode(providerName string, e provider.Event, receivedAt time.Time) (key, value []byte, err error) {
	value, err = json.Marshal(event{
		EventID:       EventID(providerName, e.ID),
		SchemaVersion: schemaVersion,
		Provider:      providerName,
		AttemptID:     e.AttemptID,
		PaymentID:     e.PaymentID,
		ProviderRef:   e.ProviderRef,
		Status:        e.Status.String(),
		FailureCode:   e.FailureCode,
		AmountMinor:   e.AmountMinor,
		Currency:      e.Currency,
		OccurredAt:    e.OccurredAt.UTC().Format(time.RFC3339Nano),
		ReceivedAt:    receivedAt.UTC().Format(receivedAtLayout),
	})
	if err != nil {
		return nil, nil, err
	}
	return []byte(e.PaymentID), value, nil
}
