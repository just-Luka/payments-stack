// Package alpha speaks the protocol of the provider "alpha": charges and
// payouts on separate paths, amounts in minor units, the idempotency key
// in a header, lower-case status words and currency codes, a decline as
// HTTP 402, and one webhook signature header.
package alpha

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
)

// Name is the provider's name.
const Name = "alpha"

// SignatureHeader carries "t=<unix seconds>,v1=<hex HMAC-SHA-256 of t.body>".
const SignatureHeader = "X-Alpha-Signature"

// Config is what the adapter needs.
type Config struct {
	// BaseURL is alpha's API root, such as "https://api.alpha.example".
	// The adapter adds "/v1/charges" and the like.
	BaseURL string
	// WebhookSecret is the shared secret of the webhook signature.
	WebhookSecret string
	HTTPClient    *http.Client
}

// Provider implements provider.Provider for alpha.
type Provider struct {
	base   string
	secret []byte
	client *http.Client
}

// New returns the adapter.
func New(cfg Config) (*Provider, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("alpha: the base URL must be an http or https URL")
	}
	if cfg.WebhookSecret == "" {
		return nil, errors.New("alpha: the webhook secret is required")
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
	Amount   int64             `json:"amount"`
	Currency string            `json:"currency"`
	Method   string            `json:"method"`
	Source   string            `json:"source"`
	Metadata map[string]string `json:"metadata"`
}

// object is a charge or a payout, in answers and in webhooks. Pointers
// tell an absent field from a zero.
type object struct {
	ID          string            `json:"id"`
	Status      string            `json:"status"`
	Amount      *int64            `json:"amount"`
	Currency    string            `json:"currency"`
	FailureCode string            `json:"failure_code"`
	Metadata    map[string]string `json:"metadata"`
}

type errorBody struct {
	Error *struct {
		Code   string `json:"code"`
		Charge string `json:"charge"`
	} `json:"error"`
}

type webhook struct {
	ID      string  `json:"id"`
	Created *int64  `json:"created"`
	Data    *object `json:"data"`
}

var methods = map[provider.Method]string{
	provider.Card:         "card",
	provider.BankTransfer: "bank_transfer",
	provider.EWallet:      "ewallet",
}

var statuses = map[string]provider.AttemptStatus{
	"pending":   provider.Pending,
	"succeeded": provider.Succeeded,
	"failed":    provider.Failed,
}

// codes maps alpha's failure codes to the gateway's.
var codes = map[string]string{
	"insufficient_funds":         provider.CodeInsufficientFunds,
	"card_declined":              provider.CodeDeclined,
	"invalid_source":             provider.CodeInvalidInstrument,
	"payment_method_unsupported": provider.CodeUnsupportedInstrument,
	"processing_error":           provider.CodeProviderError,
}

func normalise(code string) string {
	if known, ok := codes[code]; ok {
		return known
	}
	return provider.CodeUnknown
}

// Initiate implements provider.Provider.
func (p *Provider) Initiate(ctx context.Context, req provider.InitiateRequest) (provider.InitiateResult, error) {
	path := "/v1/charges"
	if req.Direction == provider.Withdrawal {
		path = "/v1/payouts"
	}
	body, err := json.Marshal(startRequest{
		Amount:   req.AmountMinor,
		Currency: strings.ToLower(req.Currency),
		Method:   methods[req.Method],
		Source:   req.InstrumentToken,
		// Alpha returns the metadata in its webhooks. That is how the
		// gateway, which keeps no state, knows the payment of a webhook.
		Metadata: map[string]string{"payment_id": req.PaymentID, "attempt_id": req.AttemptID},
	})
	if err != nil {
		return provider.InitiateResult{}, fmt.Errorf("%w: encode request: %w", provider.ErrNotTaken, err)
	}

	status, answer, err := provider.Do(ctx, p.client, provider.Call{
		Method: http.MethodPost,
		URL:    p.base + path,
		Header: http.Header{
			"Content-Type":    {"application/json"},
			"Accept":          {"application/json"},
			"Idempotency-Key": {req.AttemptID},
		},
		Body: body,
	})
	if err != nil {
		return provider.InitiateResult{}, err
	}

	switch status {
	case http.StatusOK, http.StatusCreated:
		var o object
		if err := json.Unmarshal(answer, &o); err != nil || o.ID == "" {
			return provider.InitiateResult{}, provider.Unreadable(status, "no charge in the body")
		}
		if o.Metadata["attempt_id"] != req.AttemptID {
			return provider.InitiateResult{}, provider.Unreadable(status, "the answer is for another attempt")
		}
		switch statuses[o.Status] {
		case provider.Pending, provider.Succeeded:
			return provider.InitiateResult{Accepted: true, ProviderRef: o.ID}, nil
		case provider.Failed:
			return declined(o.ID, o.FailureCode), nil
		}
		return provider.InitiateResult{}, provider.Unreadable(status, "unknown status word")
	case http.StatusPaymentRequired:
		var e errorBody
		if err := json.Unmarshal(answer, &e); err != nil || e.Error == nil || e.Error.Code == "" {
			return provider.InitiateResult{}, provider.Unreadable(status, "no error code in the body")
		}
		return declined(e.Error.Charge, e.Error.Code), nil
	case http.StatusServiceUnavailable:
		return provider.InitiateResult{}, unavailable(status, answer)
	}
	// Every other status, a 4xx included, is treated as unknown: a status
	// query then gives the definite answer.
	return provider.InitiateResult{}, provider.Unreadable(status, "unexpected status")
}

// unavailable reads a 503. Alpha's own says "service_unavailable" and
// means that nothing was processed. A 503 from anything else on the way (a
// load balancer, a proxy) may have been made up after the request was
// passed on, so it says nothing about the outcome.
func unavailable(status int, answer []byte) error {
	var e errorBody
	if err := json.Unmarshal(answer, &e); err != nil || e.Error == nil || e.Error.Code != "service_unavailable" {
		return provider.Unreadable(status, "a 503 that is not alpha's own")
	}
	return provider.NotTaken(status)
}

func declined(ref, alphaCode string) provider.InitiateResult {
	code := normalise(alphaCode)
	return provider.InitiateResult{ProviderRef: ref, DeclineCode: code, RetryableElsewhere: provider.RetryableElsewhere(code)}
}

// Status implements provider.Provider. Alpha finds a charge or a payout
// by the idempotency key that started it, so the attempt id is enough.
func (p *Provider) Status(ctx context.Context, attemptID string) (provider.StatusResult, error) {
	status, answer, err := provider.Do(ctx, p.client, provider.Call{
		Method: http.MethodGet,
		URL:    p.base + "/v1/charges/" + url.PathEscape(attemptID),
		Header: http.Header{"Accept": {"application/json"}},
	})
	if err != nil {
		return provider.StatusResult{}, err
	}

	switch status {
	case http.StatusOK:
		var o object
		if err := json.Unmarshal(answer, &o); err != nil || o.ID == "" {
			return provider.StatusResult{}, provider.Unreadable(status, "no charge in the body")
		}
		if o.Metadata["attempt_id"] != attemptID {
			return provider.StatusResult{}, provider.Unreadable(status, "the answer is for another attempt")
		}
		result := provider.StatusResult{Status: statuses[o.Status], ProviderRef: o.ID}
		switch result.Status {
		case provider.Pending, provider.Succeeded:
			return result, nil
		case provider.Failed:
			result.FailureCode = normalise(o.FailureCode)
			return result, nil
		}
		return provider.StatusResult{}, provider.Unreadable(status, "unknown status word")
	case http.StatusNotFound:
		// "Not found" lets the core give the attempt up and try another
		// provider, so it must really be alpha that says so. A 404 from
		// anything else on the way (a wrong base URL, a proxy) is not it.
		var e errorBody
		if err := json.Unmarshal(answer, &e); err != nil || e.Error == nil || e.Error.Code != "resource_missing" {
			return provider.StatusResult{}, provider.Unreadable(status, "a 404 that is not alpha's own")
		}
		return provider.StatusResult{Status: provider.NotFound}, nil
	case http.StatusServiceUnavailable:
		return provider.StatusResult{}, unavailable(status, answer)
	}
	return provider.StatusResult{}, provider.Unreadable(status, "unexpected status")
}

var currencyPattern = regexp.MustCompile(`^[a-z]{3}$`)

// ParseWebhook implements provider.Provider.
func (p *Provider) ParseWebhook(header http.Header, body []byte, now time.Time) (provider.Event, error) {
	if err := p.verify(header, body, now); err != nil {
		return provider.Event{}, err
	}

	invalid := func(reason string) (provider.Event, error) {
		return provider.Event{}, fmt.Errorf("%w: %s", provider.ErrInvalidWebhook, reason)
	}
	var w webhook
	if err := json.Unmarshal(body, &w); err != nil {
		return invalid("the body is not the expected JSON")
	}
	switch {
	case w.ID == "":
		return invalid("no event id")
	case w.Created == nil || *w.Created <= 0:
		return invalid("no time of creation")
	case w.Data == nil:
		return invalid("no data")
	case w.Data.Amount == nil:
		return invalid("no amount")
	case !currencyPattern.MatchString(w.Data.Currency):
		return invalid("currency is not three lower-case letters")
	}
	status, known := statuses[w.Data.Status]
	if !known {
		return invalid("unknown status word")
	}

	event := provider.Event{
		ID:          w.ID,
		AttemptID:   w.Data.Metadata["attempt_id"],
		PaymentID:   w.Data.Metadata["payment_id"],
		ProviderRef: w.Data.ID,
		Status:      status,
		AmountMinor: *w.Data.Amount,
		Currency:    strings.ToUpper(w.Data.Currency),
		OccurredAt:  time.Unix(*w.Created, 0).UTC(),
	}
	if status == provider.Failed {
		event.FailureCode = normalise(w.Data.FailureCode)
	}
	return event, nil
}

// verify checks the signature header: "t=<unix seconds>,v1=<hex>", where
// the hex is the HMAC-SHA-256 of the timestamp, a dot and the body.
func (p *Provider) verify(header http.Header, body []byte, now time.Time) error {
	values := header.Values(SignatureHeader)
	if len(values) != 1 {
		return fmt.Errorf("%w: expected one %s header", provider.ErrBadSignature, SignatureHeader)
	}
	timestamp, signature, ok := strings.Cut(values[0], ",v1=")
	timestamp, hasT := strings.CutPrefix(timestamp, "t=")
	if !ok || !hasT {
		return fmt.Errorf("%w: malformed %s header", provider.ErrBadSignature, SignatureHeader)
	}
	sent, err := hex.DecodeString(signature)
	if err != nil {
		return fmt.Errorf("%w: the signature is not hex", provider.ErrBadSignature)
	}

	mac := hmac.New(sha256.New, p.secret)
	mac.Write([]byte(timestamp))
	mac.Write([]byte{'.'})
	mac.Write(body)
	// The comparison takes the same time wherever the first difference is.
	if !hmac.Equal(sent, mac.Sum(nil)) {
		return fmt.Errorf("%w: the signature does not match", provider.ErrBadSignature)
	}

	// Only now is the timestamp known to come from alpha.
	unix, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || !provider.Fresh(unix, now) {
		return fmt.Errorf("%w: the timestamp is outside the tolerance", provider.ErrBadSignature)
	}
	return nil
}
