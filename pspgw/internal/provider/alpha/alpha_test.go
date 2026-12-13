package alpha_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/alpha"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/providertest"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

func adapter(t *testing.T, baseURL string) provider.Provider {
	t.Helper()
	p, err := alpha.New(alpha.Config{BaseURL: baseURL, WebhookSecret: providertest.AlphaSecret})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func againstSimulator(t *testing.T, s *sim.Server) provider.Provider {
	return adapter(t, s.AlphaURL())
}

// sign makes alpha's signature header as its documentation describes it:
// "t=<unix seconds>,v1=<hex HMAC-SHA-256 of t.body>".
func sign(secret string, body []byte, at time.Time) http.Header {
	t := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = fmt.Fprintf(mac, "%s.%s", t, body)
	return http.Header{"X-Alpha-Signature": {"t=" + t + ",v1=" + hex.EncodeToString(mac.Sum(nil))}}
}

const validWebhook = `{"id":"evt_7f3a9c21","type":"charge.succeeded","created":1796116502,` +
	`"data":{"id":"ch_000123","object":"charge","status":"succeeded","amount":25000,"currency":"eur",` +
	`"metadata":{"payment_id":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11","attempt_id":"5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01"},"created":1796116500}}`

func TestScenarios(t *testing.T)   { providertest.Scenarios(t, againstSimulator) }
func TestIdempotency(t *testing.T) { providertest.Idempotency(t, againstSimulator) }
func TestWithdrawal(t *testing.T)  { providertest.Withdrawal(t, againstSimulator) }

func TestSignatures(t *testing.T) {
	providertest.Signatures(t, againstSimulator, providertest.AlphaSecret, sign, []byte(validWebhook))
}

func TestOldSignatureWithNewTimestamp(t *testing.T) {
	p := adapter(t, "http://alpha.invalid")
	now := time.Date(2026, 12, 1, 9, 15, 3, 0, time.UTC)
	old := sign(providertest.AlphaSecret, []byte(validWebhook), now.Add(-time.Hour)).Get("X-Alpha-Signature")
	_, oldSignature, _ := strings.Cut(old, ",")

	// The signature covers the timestamp, so a recorded webhook cannot be
	// made young again.
	replayed := http.Header{"X-Alpha-Signature": {"t=" + strconv.FormatInt(now.Unix(), 10) + "," + oldSignature}}
	if _, err := p.ParseWebhook(replayed, []byte(validWebhook), now); !errors.Is(err, provider.ErrBadSignature) {
		t.Errorf("ParseWebhook() error = %v, want ErrBadSignature", err)
	}
}

func TestSignatureHeaderForms(t *testing.T) {
	p := adapter(t, "http://alpha.invalid")
	now := time.Date(2026, 12, 1, 9, 15, 3, 0, time.UTC)
	good := sign(providertest.AlphaSecret, []byte(validWebhook), now).Get("X-Alpha-Signature")
	stamp, signature, _ := strings.Cut(good, ",v1=")
	refused := map[string]string{
		"parts swapped":         "v1=" + signature + "," + stamp,
		"no timestamp":          "v1=" + signature,
		"no signature":          stamp,
		"v0 instead of v1":      stamp + ",v0=" + signature,
		"signature in base64":   stamp + ",v1=aGVsbG8=",
		"signature upper case":  stamp + ",V1=" + signature,
		"timestamp not numeric": "t=now,v1=" + signature,
		"half a signature":      stamp + ",v1=" + signature[:32],
	}
	for name, value := range refused {
		if _, err := p.ParseWebhook(http.Header{"X-Alpha-Signature": {value}}, []byte(validWebhook), now); !errors.Is(err, provider.ErrBadSignature) {
			t.Errorf("%s: ParseWebhook() error = %v, want ErrBadSignature", name, err)
		}
	}
	// Hex digits in upper case are the same bytes.
	if _, err := p.ParseWebhook(http.Header{"X-Alpha-Signature": {stamp + ",v1=" + strings.ToUpper(signature)}}, []byte(validWebhook), now); err != nil {
		t.Errorf("upper-case hex: ParseWebhook() error = %v", err)
	}
}

func TestParseWebhook(t *testing.T) {
	p := adapter(t, "http://alpha.invalid")
	now := time.Date(2026, 12, 1, 9, 15, 3, 0, time.UTC)
	event, err := p.ParseWebhook(sign(providertest.AlphaSecret, []byte(validWebhook), now), []byte(validWebhook), now)
	if err != nil {
		t.Fatal(err)
	}
	want := provider.Event{
		ID:          "evt_7f3a9c21",
		AttemptID:   "5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01",
		PaymentID:   "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11",
		ProviderRef: "ch_000123",
		Status:      provider.Succeeded,
		AmountMinor: 25000,
		Currency:    "EUR",
		OccurredAt:  time.Date(2026, 12, 1, 9, 15, 2, 0, time.UTC),
	}
	if event != want {
		t.Errorf("ParseWebhook() =\n%+v, want\n%+v", event, want)
	}

	failed := strings.NewReplacer(`"status":"succeeded"`, `"status":"failed","failure_code":"insufficient_funds"`).Replace(validWebhook)
	event, err = p.ParseWebhook(sign(providertest.AlphaSecret, []byte(failed), now), []byte(failed), now)
	if err != nil || event.Status != provider.Failed || event.FailureCode != provider.CodeInsufficientFunds {
		t.Errorf("a failed charge: ParseWebhook() = %+v, %v", event, err)
	}
	unknownCode := strings.Replace(failed, "insufficient_funds", "do_not_honor_7", 1)
	event, err = p.ParseWebhook(sign(providertest.AlphaSecret, []byte(unknownCode), now), []byte(unknownCode), now)
	if err != nil || event.FailureCode != provider.CodeUnknown {
		t.Errorf("a failure code alpha never documented: ParseWebhook() = %+v, %v", event, err)
	}
	// A failure code on a charge that did not fail is not passed on.
	stray := strings.Replace(validWebhook, `"status":"succeeded"`, `"status":"succeeded","failure_code":"card_declined"`, 1)
	event, err = p.ParseWebhook(sign(providertest.AlphaSecret, []byte(stray), now), []byte(stray), now)
	if err != nil || event.FailureCode != "" {
		t.Errorf("a stray failure code: ParseWebhook() = %+v, %v", event, err)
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
	providertest.InvalidBodies(t, againstSimulator, providertest.AlphaSecret, sign, map[string]string{
		"not JSON":                  `id=evt_1`,
		"empty object":              `{}`,
		"a JSON array":              `[]`,
		"two JSON values":           validWebhook + validWebhook,
		"no event id":               replace(`"id":"evt_7f3a9c21",`, ``),
		"event id is a number":      replace(`"id":"evt_7f3a9c21"`, `"id":7`),
		"no created":                replace(`"created":1796116502,`, ``),
		"created is zero":           replace(`"created":1796116502,`, `"created":0,`),
		"created is text":           replace(`"created":1796116502,`, `"created":"2026-12-01T09:15:02Z",`),
		"no data":                   `{"id":"evt_1","created":1796116502}`,
		"unknown status word":       replace(`"status":"succeeded"`, `"status":"refunded"`),
		"status in upper case":      replace(`"status":"succeeded"`, `"status":"SUCCEEDED"`),
		"no amount":                 replace(`"amount":25000,`, ``),
		"amount zero":               replace(`"amount":25000,`, `"amount":0,`),
		"amount negative":           replace(`"amount":25000,`, `"amount":-25000,`),
		"amount as a decimal":       replace(`"amount":25000,`, `"amount":250.00,`),
		"amount as text":            replace(`"amount":25000,`, `"amount":"25000",`),
		"amount with an exponent":   replace(`"amount":25000,`, `"amount":25e3,`),
		"amount beyond 64 bits":     replace(`"amount":25000,`, `"amount":9223372036854775808,`),
		"currency in upper case":    replace(`"currency":"eur"`, `"currency":"EUR"`),
		"currency with four chars":  replace(`"currency":"eur"`, `"currency":"euro"`),
		"no metadata":               replace(`"metadata":{"payment_id":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11","attempt_id":"5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01"},`, ``),
		"no payment id":             replace(`"payment_id":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11",`, ``),
		"payment id not a UUID":     replace(`"payment_id":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11"`, `"payment_id":"pay_1"`),
		"attempt id not a UUID":     replace(`"attempt_id":"5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01"`, `"attempt_id":""`),
		"provider reference a mile": replace(`"id":"ch_000123"`, `"id":"`+strings.Repeat("c", 200)+`"`),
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
	charge := `{"id":"ch_1","status":"pending","amount":25000,"currency":"eur","metadata":{"attempt_id":"` + providertest.AttemptID + `"}}`
	providertest.Answers(t, adapter, map[string]http.HandlerFunc{
		"500":                        respond(500, `{"error":{"code":"internal"}}`),
		"502 from something between": respond(502, `<html>Bad Gateway</html>`),
		"503 from something between": respond(503, `upstream connect error or disconnect/reset before headers`),
		"503 with another code":      respond(503, `{"error":{"code":"overloaded"}}`),
		"504":                        respond(504, ``),
		"429":                        respond(429, `{"error":{"code":"rate_limited"}}`),
		"400":                        respond(400, `{"error":{"code":"invalid_request"}}`),
		"401":                        respond(401, `{"error":{"code":"unauthorized"}}`),
		"409":                        respond(409, `{"error":{"code":"idempotency_key_reused"}}`),
		"402 without a code":         respond(402, `{}`),
		"404 that is not alpha's":    respond(404, `404 page not found`),
		"404 with another code":      respond(404, `{"error":{"code":"route_missing"}}`),
		"success that is not JSON":   respond(201, `OK`),
		"success without an id":      respond(200, `{"status":"pending"}`),
		"unknown status word":        respond(200, strings.Replace(charge, "pending", "queued", 1)),
		"no status word":             respond(200, strings.Replace(charge, `"status":"pending",`, ``, 1)),
		"answer for another attempt": respond(200, strings.Replace(charge, providertest.AttemptID, providertest.OtherID, 1)),
		"204":                        respond(204, ``),
		"a redirect":                 http.RedirectHandler("http://alpha.invalid/elsewhere", http.StatusTemporaryRedirect).ServeHTTP,
	})
}

func TestRequestShape(t *testing.T) {
	type seen struct {
		method, path, key, contentType string
		body                           map[string]any
	}
	var got []seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s := seen{method: r.Method, path: r.URL.Path, key: r.Header.Get("Idempotency-Key"), contentType: r.Header.Get("Content-Type")}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &s.body)
		got = append(got, s)
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
		}
		_, _ = io.WriteString(w, `{"id":"ch_1","status":"pending","metadata":{"attempt_id":"`+providertest.AttemptID+`"}}`)
	}))
	defer srv.Close()
	p := adapter(t, srv.URL+"/") // a trailing slash in the base URL is harmless

	deposit := providertest.Request(sim.TokenOK)
	deposit.AmountMinor = 9007199254740993 // not exact as a float64
	if _, err := p.Initiate(context.Background(), deposit); err != nil {
		t.Fatal(err)
	}
	withdrawal := providertest.Request(sim.TokenOK)
	withdrawal.Direction, withdrawal.Method = provider.Withdrawal, provider.EWallet
	if _, err := p.Initiate(context.Background(), withdrawal); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Status(context.Background(), providertest.AttemptID); err != nil {
		t.Fatal(err)
	}

	if len(got) != 3 {
		t.Fatalf("alpha saw %d requests, want 3", len(got))
	}
	if got[0].method != http.MethodPost || got[0].path != "/v1/charges" || got[0].key != providertest.AttemptID || got[0].contentType != "application/json" {
		t.Errorf("deposit request = %+v", got[0])
	}
	if got[1].path != "/v1/payouts" || got[1].body["method"] != "ewallet" {
		t.Errorf("withdrawal request = %+v", got[1])
	}
	if got[2].method != http.MethodGet || got[2].path != "/v1/charges/"+providertest.AttemptID {
		t.Errorf("status request = %+v", got[2])
	}
	body := got[0].body
	meta, _ := body["metadata"].(map[string]any)
	if body["currency"] != "eur" || body["method"] != "card" || body["source"] != deposit.InstrumentToken ||
		meta["payment_id"] != providertest.PaymentID || meta["attempt_id"] != providertest.AttemptID {
		t.Errorf("deposit body = %v", body)
	}
}

func TestLargeAmountIsSentExactly(t *testing.T) {
	var raw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		raw = string(b)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"ch_1","status":"pending","metadata":{"attempt_id":"`+providertest.AttemptID+`"}}`)
	}))
	defer srv.Close()
	req := providertest.Request(sim.TokenOK)
	req.AmountMinor = 9007199254740993
	if _, err := adapter(t, srv.URL).Initiate(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(raw, `"amount":9007199254740993,`) {
		t.Errorf("the amount was not sent digit for digit: %s", raw)
	}
}

func TestNew(t *testing.T) {
	for _, cfg := range []alpha.Config{
		{BaseURL: "", WebhookSecret: "s"},
		{BaseURL: "alpha.example", WebhookSecret: "s"},
		{BaseURL: "ftp://alpha.example", WebhookSecret: "s"},
		{BaseURL: "https://alpha.example"},
	} {
		if _, err := alpha.New(cfg); err == nil {
			t.Errorf("New(%+v) = nil error", cfg)
		}
	}
}
