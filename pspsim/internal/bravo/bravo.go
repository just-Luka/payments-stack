// Package bravo is the fake provider "bravo": one start endpoint, amounts
// as decimal strings, the idempotency key in the body, upper-case status
// words, a decline answered with 200, and a webhook signature in two
// headers.
package bravo

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/just-Luka/payments-stack/pspsim/internal/engine"
)

// Name is the provider's name in webhook paths and events.
const Name = "bravo"

// The signature is the base64 HMAC-SHA-256 of the timestamp header's
// value, a newline, and the body.
const (
	TimestampHeader = "X-Bravo-Timestamp"
	SignatureHeader = "X-Bravo-Signature"
)

// Provider serves bravo's API.
type Provider struct {
	eng    *engine.Engine
	secret []byte
}

// New returns the provider. secret signs its webhooks.
func New(eng *engine.Engine, secret string) *Provider {
	return &Provider{eng: eng, secret: []byte(secret)}
}

// Register adds bravo's routes to mux.
func (p *Provider) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /bravo/transactions", p.start)
	mux.HandleFunc("GET /bravo/transactions", p.status)
}

// startRequest is the body of a start request.
type startRequest struct {
	MerchantReference string `json:"merchantReference"`
	OrderID           string `json:"orderId"`
	Type              string `json:"type"`
	Amount            string `json:"amount"`
	Currency          string `json:"currency"`
	PaymentMethod     string `json:"paymentMethod"`
	InstrumentToken   string `json:"instrumentToken"`
}

// transaction is bravo's view of a payment, in answers and in webhooks.
type transaction struct {
	// NotificationID and OccurredAt are set in webhooks only.
	NotificationID    string `json:"notificationId,omitempty"`
	TransactionID     string `json:"transactionId"`
	MerchantReference string `json:"merchantReference"`
	OrderID           string `json:"orderId"`
	Type              string `json:"type"`
	Status            string `json:"status"`
	ReasonCode        string `json:"reasonCode,omitempty"`
	Amount            string `json:"amount"`
	Currency          string `json:"currency"`
	OccurredAt        string `json:"occurredAt,omitempty"`
}

type list struct {
	Transactions []transaction `json:"transactions"`
}

type apiError struct {
	ErrorCode    string `json:"errorCode"`
	ErrorMessage string `json:"errorMessage"`
}

var (
	amountPattern   = regexp.MustCompile(`^(0|[1-9][0-9]{0,15})\.[0-9]{2}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
	methods         = map[string]bool{"CARD": true, "BANK": true, "WALLET": true}
	kinds           = map[string]engine.Kind{"PAYIN": engine.Payin, "PAYOUT": engine.Payout}
	types           = map[engine.Kind]string{engine.Payin: "PAYIN", engine.Payout: "PAYOUT"}
	statusWords     = map[engine.Status]string{engine.Pending: "IN_PROGRESS", engine.Succeeded: "OK", engine.Failed: "KO"}
)

// reasonCodes are bravo's codes for the reasons.
var reasonCodes = map[engine.Reason]string{
	engine.InsufficientFunds: "51",
	engine.NotSupported:      "57",
	engine.InvalidInstrument: "14",
	engine.ProcessingError:   "96",
}

func (p *Provider) start(w http.ResponseWriter, r *http.Request) {
	var in startRequest
	if err := engine.ReadJSON(w, r, &in); err != nil {
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "the body is not the expected JSON")
		return
	}
	kind, knownKind := kinds[in.Type]
	amount, amountOK := parseAmount(in.Amount)
	switch {
	case in.MerchantReference == "" || len(in.MerchantReference) > 64:
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "merchantReference is required, at most 64 characters")
		return
	case !knownKind:
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "type must be PAYIN or PAYOUT")
		return
	case !amountOK || amount <= 0:
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "amount must be a positive decimal with two decimals, such as 12.50")
		return
	case !currencyPattern.MatchString(in.Currency):
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "currency must be three upper-case letters")
		return
	case !methods[in.PaymentMethod]:
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "paymentMethod must be CARD, BANK or WALLET")
		return
	case in.InstrumentToken == "":
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "instrumentToken is required")
		return
	}

	payment, result := p.eng.Start(p, engine.Request{
		Key:         in.MerchantReference,
		Kind:        kind,
		AmountMinor: amount,
		Currency:    in.Currency,
		Method:      in.PaymentMethod,
		Token:       in.InstrumentToken,
		PaymentID:   in.OrderID,
	})
	switch result {
	case engine.Unavailable:
		refuse(w, http.StatusServiceUnavailable, "UNAVAILABLE", "try again later")
		return
	case engine.Conflict:
		refuse(w, http.StatusConflict, "DUPLICATE_REFERENCE", "this merchantReference was used for another transaction")
		return
	}

	if payment.Hang && !p.eng.Hold(r.Context()) {
		// Nobody is waiting any more. Drop the connection without an answer.
		panic(http.ErrAbortHandler)
	}
	// Bravo answers a decline with 200 and the status KO. An accepted
	// transaction is always answered as IN_PROGRESS, also on a replay
	// after it moved on.
	answer := toTransaction(payment)
	if payment.Status != engine.Failed {
		answer.Status = statusWords[engine.Pending]
	}
	engine.WriteJSON(w, http.StatusOK, answer)
}

func (p *Provider) status(w http.ResponseWriter, r *http.Request) {
	reference := r.URL.Query().Get("merchantReference")
	if reference == "" {
		refuse(w, http.StatusBadRequest, "BAD_REQUEST", "the query parameter merchantReference is required")
		return
	}
	// An unknown reference is not an error here: the list is empty.
	found := list{Transactions: []transaction{}}
	if payment, ok := p.eng.Find(Name, reference); ok && payment.Key == reference {
		found.Transactions = append(found.Transactions, toTransaction(payment))
	}
	engine.WriteJSON(w, http.StatusOK, found)
}

func toTransaction(p engine.Payment) transaction {
	t := transaction{
		TransactionID:     p.Ref,
		MerchantReference: p.Key,
		OrderID:           p.PaymentID,
		Type:              types[p.Kind],
		Status:            statusWords[p.Status],
		Amount:            formatAmount(p.AmountMinor),
		Currency:          p.Currency,
	}
	if p.Status == engine.Failed {
		t.ReasonCode = reasonCodes[p.Reason]
	}
	return t
}

// formatAmount writes minor units as a decimal with two decimals.
func formatAmount(minor int64) string {
	return fmt.Sprintf("%d.%02d", minor/100, minor%100)
}

// parseAmount reads a decimal with exactly two decimals as minor units.
// The pattern keeps the number within 18 digits, so it fits an int64.
func parseAmount(s string) (int64, bool) {
	if !amountPattern.MatchString(s) {
		return 0, false
	}
	units, err1 := strconv.ParseInt(s[:len(s)-3], 10, 64)
	cents, err2 := strconv.ParseInt(s[len(s)-2:], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return units*100 + cents, true
}

func refuse(w http.ResponseWriter, status int, code, message string) {
	engine.WriteJSON(w, status, apiError{ErrorCode: code, ErrorMessage: message})
}

// Name implements engine.Dialect.
func (p *Provider) Name() string { return Name }

// Adjust implements engine.Dialect. Bravo supports what alpha does not and
// is up when alpha is down, so that a fallback from alpha succeeds.
func (p *Provider) Adjust(s engine.Scenario) engine.Scenario {
	if s == engine.Unsupported || s == engine.Down {
		return engine.OK
	}
	return s
}

// NewRef implements engine.Dialect.
func (p *Provider) NewRef(engine.Kind) string { return "TX-" + engine.RandomDigits(12) }

// NewEventID implements engine.Dialect.
func (p *Provider) NewEventID() string { return engine.RandomDigits(16) }

// Encode implements engine.Dialect.
func (p *Provider) Encode(e engine.Event) ([]byte, error) {
	t := toTransaction(e.Payment)
	t.NotificationID = e.ID
	t.Amount = formatAmount(e.AmountMinor)
	t.OccurredAt = e.At.UTC().Format(time.RFC3339)
	return json.Marshal(t)
}

// Sign implements engine.Dialect.
func (p *Provider) Sign(body []byte, now time.Time) http.Header {
	timestamp, signature := Signature(p.secret, body, now)
	return http.Header{TimestampHeader: {timestamp}, SignatureHeader: {signature}}
}

// Signature returns the values of the two signature headers for a body
// sent at now.
func Signature(secret, body []byte, now time.Time) (timestamp, signature string) {
	timestamp = strconv.FormatInt(now.Unix(), 10)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp + "\n"))
	mac.Write(body)
	return timestamp, base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
