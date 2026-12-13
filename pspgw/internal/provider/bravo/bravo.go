// Package bravo speaks the protocol of the provider "bravo": one path for
// both directions, amounts as decimal strings, the idempotency key in the
// body, upper-case status words, numeric reason codes, a decline as HTTP
// 200 with the status KO, and a webhook signature in two headers.
package bravo

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
)

// Name is the provider's name.
const Name = "bravo"

// The signature is the base64 HMAC-SHA-256 of the timestamp header's
// value (Unix seconds), a newline, and the body.
const (
	TimestampHeader = "X-Bravo-Timestamp"
	SignatureHeader = "X-Bravo-Signature"
)

// Config is what the adapter needs.
type Config struct {
	// BaseURL is bravo's API root, such as "https://gateway.bravo.example".
	// The adapter adds "/transactions".
	BaseURL string
	// WebhookSecret is the shared secret of the webhook signature.
	WebhookSecret string
	HTTPClient    *http.Client
}

// Provider implements provider.Provider for bravo.
type Provider struct {
	base   string
	secret []byte
	client *http.Client
}

// New returns the adapter.
func New(cfg Config) (*Provider, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("bravo: the base URL must be an http or https URL")
	}
	if cfg.WebhookSecret == "" {
		return nil, errors.New("bravo: the webhook secret is required")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = provider.NewHTTPClient()
	}
	return &Provider{base: strings.TrimRight(cfg.BaseURL, "/"), secret: []byte(cfg.WebhookSecret), client: cfg.HTTPClient}, nil
}

// Name implements provider.Provider.
func (p *Provider) Name() string { return Name }

// startRequest is the body of a start request.
type startRequest struct {
	// MerchantReference is bravo's idempotency key.
	MerchantReference string `json:"merchantReference"`
	// OrderID comes back in webhooks. That is how the gateway, which
	// keeps no state, knows the payment of a webhook.
	OrderID         string `json:"orderId"`
	Type            string `json:"type"`
	Amount          string `json:"amount"`
	Currency        string `json:"currency"`
	PaymentMethod   string `json:"paymentMethod"`
	InstrumentToken string `json:"instrumentToken"`
}

// transaction is bravo's view of a payment, in answers and in webhooks.
type transaction struct {
	NotificationID    string `json:"notificationId"`
	TransactionID     string `json:"transactionId"`
	MerchantReference string `json:"merchantReference"`
	OrderID           string `json:"orderId"`
	Status            string `json:"status"`
	ReasonCode        string `json:"reasonCode"`
	Amount            string `json:"amount"`
	Currency          string `json:"currency"`
	OccurredAt        string `json:"occurredAt"`
}

// list is the answer to a status query. A nil slice means the field was
// absent, which is not the same as an empty list.
type list struct {
	Transactions []transaction `json:"transactions"`
}

var methods = map[provider.Method]string{
	provider.Card:         "CARD",
	provider.BankTransfer: "BANK",
	provider.EWallet:      "WALLET",
}

var statuses = map[string]provider.AttemptStatus{
	"IN_PROGRESS": provider.Pending,
	"OK":          provider.Succeeded,
	"KO":          provider.Failed,
}

// codes maps bravo's reason codes to the gateway's.
var codes = map[string]string{
	"05": provider.CodeDeclined,
	"14": provider.CodeInvalidInstrument,
	"51": provider.CodeInsufficientFunds,
	"57": provider.CodeUnsupportedInstrument,
	"96": provider.CodeProviderError,
}

func normalise(code string) string {
	if known, ok := codes[code]; ok {
		return known
	}
	return provider.CodeUnknown
}

// Initiate implements provider.Provider.
func (p *Provider) Initiate(ctx context.Context, req provider.InitiateRequest) (provider.InitiateResult, error) {
	if !twoDecimals(req.Currency) {
		// Declined here, without a call: bravo's amount format cannot
		// carry this currency safely. Another provider may.
		return provider.InitiateResult{
			DeclineCode:        provider.CodeUnsupportedCurrency,
			RetryableElsewhere: provider.RetryableElsewhere(provider.CodeUnsupportedCurrency),
		}, nil
	}
	amount, err := formatAmount(req.AmountMinor)
	if err != nil {
		return provider.InitiateResult{}, fmt.Errorf("%w: %w", provider.ErrNotTaken, err)
	}
	kind := "PAYIN"
	if req.Direction == provider.Withdrawal {
		kind = "PAYOUT"
	}
	body, err := json.Marshal(startRequest{
		MerchantReference: req.AttemptID,
		OrderID:           req.PaymentID,
		Type:              kind,
		Amount:            amount,
		Currency:          req.Currency,
		PaymentMethod:     methods[req.Method],
		InstrumentToken:   req.InstrumentToken,
	})
	if err != nil {
		return provider.InitiateResult{}, fmt.Errorf("%w: encode request: %w", provider.ErrNotTaken, err)
	}

	status, answer, err := provider.Do(ctx, p.client, provider.Call{
		Method: http.MethodPost,
		URL:    p.base + "/transactions",
		Header: http.Header{"Content-Type": {"application/json"}, "Accept": {"application/json"}},
		Body:   body,
	})
	if err != nil {
		return provider.InitiateResult{}, err
	}
	if status == http.StatusServiceUnavailable {
		return provider.InitiateResult{}, unavailable(status, answer)
	}
	if status != http.StatusOK {
		// A 4xx included: a status query then gives the definite answer.
		return provider.InitiateResult{}, provider.Unreadable(status, "unexpected status")
	}

	var t transaction
	if err := json.Unmarshal(answer, &t); err != nil || t.TransactionID == "" {
		return provider.InitiateResult{}, provider.Unreadable(status, "no transaction in the body")
	}
	if t.MerchantReference != req.AttemptID {
		return provider.InitiateResult{}, provider.Unreadable(status, "the answer is for another reference")
	}
	switch statuses[t.Status] {
	case provider.Pending, provider.Succeeded:
		return provider.InitiateResult{Accepted: true, ProviderRef: t.TransactionID}, nil
	case provider.Failed:
		code := normalise(t.ReasonCode)
		return provider.InitiateResult{ProviderRef: t.TransactionID, DeclineCode: code, RetryableElsewhere: provider.RetryableElsewhere(code)}, nil
	}
	return provider.InitiateResult{}, provider.Unreadable(status, "unknown status word")
}

// unavailable reads a 503. Bravo's own says "UNAVAILABLE" and means that
// nothing was processed. A 503 from anything else on the way (a load
// balancer, a proxy) may have been made up after the request was passed
// on, so it says nothing about the outcome.
func unavailable(status int, answer []byte) error {
	var e struct {
		ErrorCode string `json:"errorCode"`
	}
	if err := json.Unmarshal(answer, &e); err != nil || e.ErrorCode != "UNAVAILABLE" {
		return provider.Unreadable(status, "a 503 that is not bravo's own")
	}
	return provider.NotTaken(status)
}

// Status implements provider.Provider.
func (p *Provider) Status(ctx context.Context, attemptID string) (provider.StatusResult, error) {
	status, answer, err := provider.Do(ctx, p.client, provider.Call{
		Method: http.MethodGet,
		URL:    p.base + "/transactions?merchantReference=" + url.QueryEscape(attemptID),
		Header: http.Header{"Accept": {"application/json"}},
	})
	if err != nil {
		return provider.StatusResult{}, err
	}
	if status == http.StatusServiceUnavailable {
		return provider.StatusResult{}, unavailable(status, answer)
	}
	if status != http.StatusOK {
		return provider.StatusResult{}, provider.Unreadable(status, "unexpected status")
	}

	var found list
	if err := json.Unmarshal(answer, &found); err != nil || found.Transactions == nil {
		// "Not found" lets the core give the attempt up and try another
		// provider. Only bravo's own empty list means that; a body
		// without the list does not.
		return provider.StatusResult{}, provider.Unreadable(status, "no list of transactions in the body")
	}
	if len(found.Transactions) == 0 {
		return provider.StatusResult{Status: provider.NotFound}, nil
	}
	if len(found.Transactions) > 1 {
		return provider.StatusResult{}, provider.Unreadable(status, "more than one transaction for one reference")
	}
	t := found.Transactions[0]
	if t.TransactionID == "" || t.MerchantReference != attemptID {
		return provider.StatusResult{}, provider.Unreadable(status, "the answer is for another reference")
	}
	result := provider.StatusResult{Status: statuses[t.Status], ProviderRef: t.TransactionID}
	switch result.Status {
	case provider.Pending, provider.Succeeded:
		return result, nil
	case provider.Failed:
		result.FailureCode = normalise(t.ReasonCode)
		return result, nil
	}
	return provider.StatusResult{}, provider.Unreadable(status, "unknown status word")
}

// ParseWebhook implements provider.Provider.
func (p *Provider) ParseWebhook(header http.Header, body []byte, now time.Time) (provider.Event, error) {
	if err := p.verify(header, body, now); err != nil {
		return provider.Event{}, err
	}

	invalid := func(reason string) (provider.Event, error) {
		return provider.Event{}, fmt.Errorf("%w: %s", provider.ErrInvalidWebhook, reason)
	}
	var t transaction
	if err := json.Unmarshal(body, &t); err != nil {
		return invalid("the body is not the expected JSON")
	}
	if t.NotificationID == "" {
		return invalid("no notification id")
	}
	status, known := statuses[t.Status]
	if !known {
		return invalid("unknown status word")
	}
	if !provider.IsCurrency(t.Currency) || !twoDecimals(t.Currency) {
		return invalid("a currency whose amounts cannot be converted")
	}
	amount, err := parseAmount(t.Amount)
	if err != nil {
		return invalid("amount: " + err.Error())
	}
	occurredAt, err := time.Parse(time.RFC3339, t.OccurredAt)
	if err != nil {
		return invalid("occurredAt is not an RFC 3339 time")
	}

	event := provider.Event{
		ID:          t.NotificationID,
		AttemptID:   t.MerchantReference,
		PaymentID:   t.OrderID,
		ProviderRef: t.TransactionID,
		Status:      status,
		AmountMinor: amount,
		Currency:    t.Currency,
		OccurredAt:  occurredAt.UTC(),
	}
	if status == provider.Failed {
		event.FailureCode = normalise(t.ReasonCode)
	}
	return event, nil
}

// verify checks the two signature headers.
func (p *Provider) verify(header http.Header, body []byte, now time.Time) error {
	timestamps, signatures := header.Values(TimestampHeader), header.Values(SignatureHeader)
	if len(timestamps) != 1 || len(signatures) != 1 {
		return fmt.Errorf("%w: expected one %s and one %s header", provider.ErrBadSignature, TimestampHeader, SignatureHeader)
	}
	sent, err := base64.StdEncoding.DecodeString(signatures[0])
	if err != nil {
		return fmt.Errorf("%w: the signature is not base64", provider.ErrBadSignature)
	}

	mac := hmac.New(sha256.New, p.secret)
	mac.Write([]byte(timestamps[0]))
	mac.Write([]byte{'\n'})
	mac.Write(body)
	// The comparison takes the same time wherever the first difference is.
	if !hmac.Equal(sent, mac.Sum(nil)) {
		return fmt.Errorf("%w: the signature does not match", provider.ErrBadSignature)
	}

	// Only now is the timestamp known to come from bravo.
	unix, err := strconv.ParseInt(timestamps[0], 10, 64)
	if err != nil || !provider.Fresh(unix, now) {
		return fmt.Errorf("%w: the timestamp is outside the tolerance", provider.ErrBadSignature)
	}
	return nil
}
