// Package alpha is the fake provider "alpha": two start endpoints, amounts
// in minor units, an idempotency header, lower-case status words, and a
// webhook signature in one header.
package alpha

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/just-Luka/payments-stack/pspsim/internal/engine"
)

// Name is the provider's name in webhook paths and events.
const Name = "alpha"

// SignatureHeader carries "t=<unix seconds>,v1=<hex HMAC-SHA-256 of t.body>".
const SignatureHeader = "X-Alpha-Signature"

// Provider serves alpha's API.
type Provider struct {
	eng    *engine.Engine
	secret []byte
}

// New returns the provider. secret signs its webhooks.
func New(eng *engine.Engine, secret string) *Provider {
	return &Provider{eng: eng, secret: []byte(secret)}
}

// Register adds alpha's routes to mux.
func (p *Provider) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /alpha/v1/charges", func(w http.ResponseWriter, r *http.Request) { p.start(w, r, engine.Payin) })
	mux.HandleFunc("POST /alpha/v1/payouts", func(w http.ResponseWriter, r *http.Request) { p.start(w, r, engine.Payout) })
	mux.HandleFunc("GET /alpha/v1/charges/{id}", p.status)
}

// startRequest is the body of a start request.
type startRequest struct {
	Amount   *int64            `json:"amount"`
	Currency string            `json:"currency"` // lower case
	Method   string            `json:"method"`
	Source   string            `json:"source"`
	Metadata map[string]string `json:"metadata"`
}

// object is a charge or a payout, in answers and in webhooks.
type object struct {
	ID          string            `json:"id"`
	Object      string            `json:"object"`
	Status      string            `json:"status"`
	Amount      int64             `json:"amount"`
	Currency    string            `json:"currency"`
	FailureCode string            `json:"failure_code,omitempty"`
	Metadata    map[string]string `json:"metadata"`
	Created     int64             `json:"created"`
}

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	// Charge is the id of the charge or payout that was refused.
	Charge string `json:"charge,omitempty"`
}

type errorBody struct {
	Error apiError `json:"error"`
}

// webhook is the body of a webhook.
type webhook struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Created int64  `json:"created"`
	Data    object `json:"data"`
}

var (
	currencyPattern = regexp.MustCompile(`^[a-z]{3}$`)
	methods         = map[string]bool{"card": true, "bank_transfer": true, "ewallet": true}
)

// failureCodes are alpha's words for the reasons.
var failureCodes = map[engine.Reason]string{
	engine.InsufficientFunds: "insufficient_funds",
	engine.NotSupported:      "payment_method_unsupported",
	engine.InvalidInstrument: "invalid_source",
	engine.ProcessingError:   "processing_error",
}

func (p *Provider) start(w http.ResponseWriter, r *http.Request, kind engine.Kind) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 255 {
		refuse(w, http.StatusBadRequest, "idempotency_key_missing", "the header Idempotency-Key is required")
		return
	}
	var in startRequest
	if err := engine.ReadJSON(w, r, &in); err != nil {
		refuse(w, http.StatusBadRequest, "invalid_request", "the body is not the expected JSON")
		return
	}
	switch {
	case in.Amount == nil || *in.Amount <= 0:
		refuse(w, http.StatusBadRequest, "invalid_request", "amount must be a positive integer of minor units")
		return
	case !currencyPattern.MatchString(in.Currency):
		refuse(w, http.StatusBadRequest, "invalid_request", "currency must be three lower-case letters")
		return
	case !methods[in.Method]:
		refuse(w, http.StatusBadRequest, "invalid_request", "method must be card, bank_transfer or ewallet")
		return
	case in.Source == "":
		refuse(w, http.StatusBadRequest, "invalid_request", "source is required")
		return
	}

	payment, result := p.eng.Start(p, engine.Request{
		Key:         key,
		Kind:        kind,
		AmountMinor: *in.Amount,
		Currency:    strings.ToUpper(in.Currency),
		Method:      in.Method,
		Token:       in.Source,
		PaymentID:   in.Metadata["payment_id"],
	})
	switch result {
	case engine.Unavailable:
		refuse(w, http.StatusServiceUnavailable, "service_unavailable", "try again later")
		return
	case engine.Conflict:
		refuse(w, http.StatusConflict, "idempotency_key_reused", "this Idempotency-Key was used for another request")
		return
	case engine.Replayed:
		w.Header().Set("Idempotent-Replayed", "true")
	}

	if payment.Hang && !p.eng.Hold(r.Context()) {
		// Nobody is waiting any more. Drop the connection without an answer.
		panic(http.ErrAbortHandler)
	}
	if payment.Status == engine.Failed {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusPaymentRequired)
		_ = json.NewEncoder(w).Encode(errorBody{Error: apiError{
			Code:    failureCodes[payment.Reason],
			Message: "the payment was declined",
			Charge:  payment.Ref,
		}})
		return
	}
	// The answer to a start is always "pending", also on a replay after
	// the payment moved on: the caller learns the outcome from the webhook
	// or from a status query.
	accepted := toObject(payment)
	accepted.Status, accepted.FailureCode = "pending", ""
	engine.WriteJSON(w, http.StatusCreated, accepted)
}

func (p *Provider) status(w http.ResponseWriter, r *http.Request) {
	// A charge or a payout, by alpha's id or by the Idempotency-Key that
	// started it. The key is what a caller has when the answer to its
	// start request never arrived.
	payment, ok := p.eng.Find(Name, r.PathValue("id"))
	if !ok {
		refuse(w, http.StatusNotFound, "resource_missing", "no such charge or payout")
		return
	}
	engine.WriteJSON(w, http.StatusOK, toObject(payment))
}

func toObject(p engine.Payment) object {
	o := object{
		ID:       p.Ref,
		Object:   "charge",
		Status:   string(p.Status),
		Amount:   p.AmountMinor,
		Currency: strings.ToLower(p.Currency),
		Metadata: map[string]string{"payment_id": p.PaymentID, "attempt_id": p.Key},
		Created:  p.CreatedAt.Unix(),
	}
	if p.Kind == engine.Payout {
		o.Object = "payout"
	}
	if p.Status == engine.Failed {
		o.FailureCode = failureCodes[p.Reason]
	}
	return o
}

func refuse(w http.ResponseWriter, status int, code, message string) {
	engine.WriteJSON(w, status, errorBody{Error: apiError{Code: code, Message: message}})
}

// Name implements engine.Dialect.
func (p *Provider) Name() string { return Name }

// Adjust implements engine.Dialect. Alpha plays every scenario as written.
func (p *Provider) Adjust(s engine.Scenario) engine.Scenario { return s }

// NewRef implements engine.Dialect.
func (p *Provider) NewRef(k engine.Kind) string {
	if k == engine.Payout {
		return "po_" + engine.RandomHex(6)
	}
	return "ch_" + engine.RandomHex(6)
}

// NewEventID implements engine.Dialect.
func (p *Provider) NewEventID() string { return "evt_" + engine.RandomHex(8) }

// Encode implements engine.Dialect.
func (p *Provider) Encode(e engine.Event) ([]byte, error) {
	data := toObject(e.Payment)
	data.Amount = e.AmountMinor
	return json.Marshal(webhook{
		ID:      e.ID,
		Type:    data.Object + "." + data.Status,
		Created: e.At.Unix(),
		Data:    data,
	})
}

// Sign implements engine.Dialect.
func (p *Provider) Sign(body []byte, now time.Time) http.Header {
	return http.Header{SignatureHeader: {Signature(p.secret, body, now)}}
}

// Signature returns the value of the signature header for a body sent at now.
func Signature(secret, body []byte, now time.Time) string {
	t := strconv.FormatInt(now.Unix(), 10)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(t + "."))
	mac.Write(body)
	return "t=" + t + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}
