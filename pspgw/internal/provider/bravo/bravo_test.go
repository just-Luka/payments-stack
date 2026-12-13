package bravo_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/bravo"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/providertest"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

func adapter(t *testing.T, baseURL string) provider.Provider {
	t.Helper()
	p, err := bravo.New(bravo.Config{BaseURL: baseURL, WebhookSecret: providertest.BravoSecret})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func againstSimulator(t *testing.T, s *sim.Server) provider.Provider {
	return adapter(t, s.BravoURL())
}

// sign makes bravo's two signature headers as its documentation describes
// them: the timestamp in Unix seconds, and the base64 HMAC-SHA-256 of the
// timestamp, a newline, and the body.
func sign(secret string, body []byte, at time.Time) http.Header {
	timestamp := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("\n"))
	mac.Write(body)
	return http.Header{
		"X-Bravo-Timestamp": {timestamp},
		"X-Bravo-Signature": {base64.StdEncoding.EncodeToString(mac.Sum(nil))},
	}
}

const validWebhook = `{"notificationId":"8841207","transactionId":"TX-8841207",` +
	`"merchantReference":"7f1d2a90-0c55-4e0b-b6a8-9c1e4d2f6b02","orderId":"c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22",` +
	`"type":"PAYIN","status":"KO","reasonCode":"51","amount":"1200.00","currency":"USD","occurredAt":"2026-12-02T10:40:00Z"}`

func TestScenarios(t *testing.T)   { providertest.Scenarios(t, againstSimulator) }
func TestIdempotency(t *testing.T) { providertest.Idempotency(t, againstSimulator) }
func TestWithdrawal(t *testing.T)  { providertest.Withdrawal(t, againstSimulator) }

func TestSignatures(t *testing.T) {
	providertest.Signatures(t, againstSimulator, providertest.BravoSecret, sign, []byte(validWebhook))
}

func TestOldSignatureWithNewTimestamp(t *testing.T) {
	p := adapter(t, "http://bravo.invalid")
	now := time.Date(2026, 12, 2, 10, 40, 1, 0, time.UTC)
	replayed := sign(providertest.BravoSecret, []byte(validWebhook), now.Add(-time.Hour))

	// The signature covers the timestamp, so a recorded webhook cannot be
	// made young again.
	replayed.Set("X-Bravo-Timestamp", strconv.FormatInt(now.Unix(), 10))
	if _, err := p.ParseWebhook(replayed, []byte(validWebhook), now); !errors.Is(err, provider.ErrBadSignature) {
		t.Errorf("ParseWebhook() error = %v, want ErrBadSignature", err)
	}
}

func TestSignatureHeaderForms(t *testing.T) {
	p := adapter(t, "http://bravo.invalid")
	now := time.Date(2026, 12, 2, 10, 40, 1, 0, time.UTC)
	good := sign(providertest.BravoSecret, []byte(validWebhook), now)
	raw, _ := base64.StdEncoding.DecodeString(good.Get("X-Bravo-Signature"))

	refused := map[string]func(h http.Header){
		"signature in hex":       func(h http.Header) { h.Set("X-Bravo-Signature", strings.Repeat("ab", 32)) },
		"signature without pad":  func(h http.Header) { h.Set("X-Bravo-Signature", base64.RawStdEncoding.EncodeToString(raw)) },
		"signature half as long": func(h http.Header) { h.Set("X-Bravo-Signature", base64.StdEncoding.EncodeToString(raw[:16])) },
		"timestamp in ms":        func(h http.Header) { h.Set("X-Bravo-Timestamp", h.Get("X-Bravo-Timestamp")+"000") },
		"timestamp as a date":    func(h http.Header) { h.Set("X-Bravo-Timestamp", now.Format(time.RFC3339)) },
		"timestamp with a space": func(h http.Header) { h.Set("X-Bravo-Timestamp", h.Get("X-Bravo-Timestamp")+" ") },
		"alpha's header instead": func(h http.Header) {
			h.Set("X-Alpha-Signature", h.Get("X-Bravo-Signature"))
			h.Del("X-Bravo-Signature")
		},
		"only the timestamp":      func(h http.Header) { h.Del("X-Bravo-Signature") },
		"only the signature":      func(h http.Header) { h.Del("X-Bravo-Timestamp") },
		"two different timestamp": func(h http.Header) { h.Add("X-Bravo-Timestamp", "1") },
	}
	for name, breakIt := range refused {
		h := good.Clone()
		breakIt(h)
		if _, err := p.ParseWebhook(h, []byte(validWebhook), now); !errors.Is(err, provider.ErrBadSignature) {
			t.Errorf("%s: ParseWebhook() error = %v, want ErrBadSignature", name, err)
		}
	}

	// A timestamp that is signed but not a number is refused as well: the
	// age of the webhook cannot be told.
	body := []byte(validWebhook)
	mac := hmac.New(sha256.New, []byte(providertest.BravoSecret))
	mac.Write([]byte("soon\n"))
	mac.Write(body)
	h := http.Header{"X-Bravo-Timestamp": {"soon"}, "X-Bravo-Signature": {base64.StdEncoding.EncodeToString(mac.Sum(nil))}}
	if _, err := p.ParseWebhook(h, body, now); !errors.Is(err, provider.ErrBadSignature) {
		t.Errorf("signed non-numeric timestamp: ParseWebhook() error = %v, want ErrBadSignature", err)
	}
}

func TestParseWebhook(t *testing.T) {
	p := adapter(t, "http://bravo.invalid")
	now := time.Date(2026, 12, 2, 10, 40, 1, 0, time.UTC)
	event, err := p.ParseWebhook(sign(providertest.BravoSecret, []byte(validWebhook), now), []byte(validWebhook), now)
	if err != nil {
		t.Fatal(err)
	}
	want := provider.Event{
		ID:          "8841207",
		AttemptID:   "7f1d2a90-0c55-4e0b-b6a8-9c1e4d2f6b02",
		PaymentID:   "c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22",
		ProviderRef: "TX-8841207",
		Status:      provider.Failed,
		FailureCode: provider.CodeInsufficientFunds,
		AmountMinor: 120000,
		Currency:    "USD",
		OccurredAt:  time.Date(2026, 12, 2, 10, 40, 0, 0, time.UTC),
	}
	if event != want {
		t.Errorf("ParseWebhook() =\n%+v, want\n%+v", event, want)
	}

	tests := []struct {
		name      string
		old, with string
		check     func(e provider.Event) bool
	}{
		{"succeeded", `"status":"KO","reasonCode":"51"`, `"status":"OK"`, func(e provider.Event) bool { return e.Status == provider.Succeeded && e.FailureCode == "" }},
		{"in progress", `"status":"KO","reasonCode":"51"`, `"status":"IN_PROGRESS"`, func(e provider.Event) bool { return e.Status == provider.Pending }},
		{"a reason code on a success is not passed on", `"status":"KO"`, `"status":"OK"`, func(e provider.Event) bool { return e.FailureCode == "" }},
		{"a reason code bravo never documented", `"reasonCode":"51"`, `"reasonCode":"N7"`, func(e provider.Event) bool { return e.FailureCode == provider.CodeUnknown }},
		{"no reason code", `,"reasonCode":"51"`, ``, func(e provider.Event) bool { return e.FailureCode == provider.CodeUnknown }},
		{"amount with one decimal", `"amount":"1200.00"`, `"amount":"1200.5"`, func(e provider.Event) bool { return e.AmountMinor == 120050 }},
		{"amount without decimals", `"amount":"1200.00"`, `"amount":"1200"`, func(e provider.Event) bool { return e.AmountMinor == 120000 }},
		{"the smallest amount", `"amount":"1200.00"`, `"amount":"0.01"`, func(e provider.Event) bool { return e.AmountMinor == 1 }},
		{"time with an offset becomes UTC", `"2026-12-02T10:40:00Z"`, `"2026-12-02T12:40:00+02:00"`, func(e provider.Event) bool {
			return e.OccurredAt.Equal(want.OccurredAt) && e.OccurredAt.Location() == time.UTC
		}},
	}
	for _, tt := range tests {
		body := strings.Replace(validWebhook, tt.old, tt.with, 1)
		if body == validWebhook {
			t.Fatalf("%s: the test did not change the body", tt.name)
		}
		event, err := p.ParseWebhook(sign(providertest.BravoSecret, []byte(body), now), []byte(body), now)
		if err != nil || !tt.check(event) {
			t.Errorf("%s: ParseWebhook() = %+v, %v", tt.name, event, err)
		}
	}
}

func TestInvalidBodies(t *testing.T) {
	replace := func(old, with string) string {
		out := strings.Replace(validWebhook, old, with, 1)
		if out == validWebhook {
			t.Fatalf("the test did not change the body: %q", old)
		}
		return out
	}
	providertest.InvalidBodies(t, againstSimulator, providertest.BravoSecret, sign, map[string]string{
		"not JSON":                  `notificationId=1`,
		"empty object":              `{}`,
		"two JSON values":           validWebhook + validWebhook,
		"no notification id":        replace(`"notificationId":"8841207",`, ``),
		"notification id a number":  replace(`"notificationId":"8841207"`, `"notificationId":8841207`),
		"unknown status word":       replace(`"status":"KO"`, `"status":"REVERSED"`),
		"status in lower case":      replace(`"status":"KO"`, `"status":"ko"`),
		"alpha's status word":       replace(`"status":"KO"`, `"status":"failed"`),
		"no amount":                 replace(`"amount":"1200.00",`, ``),
		"amount as a number":        replace(`"amount":"1200.00"`, `"amount":1200.00`),
		"amount with three decimal": replace(`"amount":"1200.00"`, `"amount":"1200.000"`),
		"amount with a comma":       replace(`"amount":"1200.00"`, `"amount":"1200,00"`),
		"amount negative":           replace(`"amount":"1200.00"`, `"amount":"-1200.00"`),
		"amount zero":               replace(`"amount":"1200.00"`, `"amount":"0.00"`),
		"amount with an exponent":   replace(`"amount":"1200.00"`, `"amount":"12e2"`),
		"amount beyond 64 bits":     replace(`"amount":"1200.00"`, `"amount":"92233720368547758.08"`),
		"currency in lower case":    replace(`"currency":"USD"`, `"currency":"usd"`),
		"currency without decimals": replace(`"currency":"USD"`, `"currency":"JPY"`),
		"currency with three":       replace(`"currency":"USD"`, `"currency":"KWD"`),
		"no time":                   replace(`,"occurredAt":"2026-12-02T10:40:00Z"`, ``),
		"time without a zone":       replace(`"2026-12-02T10:40:00Z"`, `"2026-12-02T10:40:00"`),
		"time as a number":          replace(`"2026-12-02T10:40:00Z"`, `1796208000`),
		"no order id":               replace(`"orderId":"c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22",`, ``),
		"order id not a UUID":       replace(`"orderId":"c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22"`, `"orderId":"order-1"`),
		"reference not a UUID":      replace(`"merchantReference":"7f1d2a90-0c55-4e0b-b6a8-9c1e4d2f6b02"`, `"merchantReference":"ref"`),
	})
}

func TestAnswersThatAreNotUnderstood(t *testing.T) {
	respond := func(status int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}
	tx := `{"transactionId":"TX-1","merchantReference":"` + providertest.AttemptID + `","status":"IN_PROGRESS","amount":"250.00","currency":"EUR"}`
	// Each answer is given to the start request and, as the only element
	// of the list, to the status query.
	both := func(status int, transaction string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				respond(status, `{"transactions":[`+transaction+`]}`)(w, r)
				return
			}
			respond(status, transaction)(w, r)
		}
	}
	providertest.Answers(t, adapter, map[string]http.HandlerFunc{
		"500":                          respond(500, `{"errorCode":"INTERNAL"}`),
		"502 from something between":   respond(502, `<html>Bad Gateway</html>`),
		"503 from something between":   respond(503, `upstream connect error or disconnect/reset before headers`),
		"503 with another code":        respond(503, `{"errorCode":"MAINTENANCE"}`),
		"400":                          respond(400, `{"errorCode":"BAD_REQUEST"}`),
		"404":                          respond(404, `{"transactions":[]}`),
		"409":                          respond(409, `{"errorCode":"DUPLICATE_REFERENCE"}`),
		"201":                          both(201, tx),
		"success that is not JSON":     respond(200, `OK`),
		"an empty object":              respond(200, `{}`),
		"the list is null":             respond(200, `{"transactions":null}`),
		"unknown status word":          both(200, strings.Replace(tx, "IN_PROGRESS", "QUEUED", 1)),
		"alpha's status word":          both(200, strings.Replace(tx, "IN_PROGRESS", "pending", 1)),
		"no transaction id":            both(200, strings.Replace(tx, `"transactionId":"TX-1",`, ``, 1)),
		"answer for another reference": both(200, strings.Replace(tx, providertest.AttemptID, providertest.OtherID, 1)),
		"a redirect":                   http.RedirectHandler("http://bravo.invalid/elsewhere", http.StatusTemporaryRedirect).ServeHTTP,
	})
}

func TestStatusWithTwoTransactionsIsUnknown(t *testing.T) {
	tx := `{"transactionId":"TX-1","merchantReference":"` + providertest.AttemptID + `","status":"OK"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"transactions":[`+tx+`,`+strings.Replace(tx, "TX-1", "TX-2", 1)+`]}`)
	}))
	defer srv.Close()
	if result, err := adapter(t, srv.URL).Status(context.Background(), providertest.AttemptID); !errors.Is(err, provider.ErrUnknown) {
		t.Errorf("Status() = %+v, %v; want ErrUnknown", result, err)
	}
}

func TestRequestShape(t *testing.T) {
	type seen struct {
		method, path, query, raw string
		body                     map[string]any
	}
	var got []seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		s := seen{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, raw: string(raw)}
		_ = json.Unmarshal(raw, &s.body)
		got = append(got, s)
		tx := `{"transactionId":"TX-1","merchantReference":"` + providertest.AttemptID + `","status":"IN_PROGRESS"}`
		if r.Method == http.MethodGet {
			tx = `{"transactions":[` + tx + `]}`
		}
		_, _ = io.WriteString(w, tx)
	}))
	defer srv.Close()
	p := adapter(t, srv.URL+"/") // a trailing slash in the base URL is harmless

	deposit := providertest.Request(sim.TokenOK)
	deposit.AmountMinor = 9007199254740993 // not exact as a float64
	if _, err := p.Initiate(context.Background(), deposit); err != nil {
		t.Fatal(err)
	}
	withdrawal := providertest.Request(sim.TokenOK)
	withdrawal.Direction, withdrawal.Method, withdrawal.AmountMinor = provider.Withdrawal, provider.BankTransfer, 5
	if _, err := p.Initiate(context.Background(), withdrawal); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Status(context.Background(), providertest.AttemptID); err != nil {
		t.Fatal(err)
	}

	if len(got) != 3 {
		t.Fatalf("bravo saw %d requests, want 3", len(got))
	}
	body := got[0].body
	if got[0].method != http.MethodPost || got[0].path != "/transactions" ||
		body["merchantReference"] != providertest.AttemptID || body["orderId"] != providertest.PaymentID ||
		body["type"] != "PAYIN" || body["currency"] != "EUR" || body["paymentMethod"] != "CARD" ||
		body["instrumentToken"] != deposit.InstrumentToken {
		t.Errorf("deposit request = %+v", got[0])
	}
	// The amount is a JSON string, digit for digit.
	if !strings.Contains(got[0].raw, `"amount":"90071992547409.93"`) {
		t.Errorf("deposit amount: %s", got[0].raw)
	}
	if got[1].body["type"] != "PAYOUT" || got[1].body["paymentMethod"] != "BANK" || got[1].body["amount"] != "0.05" {
		t.Errorf("withdrawal request = %+v", got[1])
	}
	if got[2].method != http.MethodGet || got[2].path != "/transactions" || got[2].query != "merchantReference="+providertest.AttemptID {
		t.Errorf("status request = %+v", got[2])
	}
}

func TestCurrencyWithoutTwoDecimalsIsDeclinedWithoutACall(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer srv.Close()
	p := adapter(t, srv.URL)

	for _, currency := range []string{"JPY", "KWD"} {
		req := providertest.Request(sim.TokenOK)
		req.Currency = currency
		result, err := p.Initiate(context.Background(), req)
		if err != nil || result.Accepted || result.DeclineCode != provider.CodeUnsupportedCurrency || !result.RetryableElsewhere {
			t.Errorf("%s: Initiate() = %+v, %v; want a decline that another provider may take", currency, result, err)
		}
	}
	if called {
		t.Error("bravo was called for a currency whose amount cannot be written")
	}
}

func TestNew(t *testing.T) {
	for _, cfg := range []bravo.Config{
		{BaseURL: "", WebhookSecret: "s"},
		{BaseURL: "bravo.example", WebhookSecret: "s"},
		{BaseURL: "https://bravo.example"},
	} {
		if _, err := bravo.New(cfg); err == nil {
			t.Errorf("New(%+v) = nil error", cfg)
		}
	}
}
