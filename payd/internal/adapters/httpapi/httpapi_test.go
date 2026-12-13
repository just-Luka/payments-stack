package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/adapters/httpapi"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/memstore"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/auth"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
	"github.com/just-Luka/payments-stack/payd/routing"
)

const (
	apiToken        = "test-token-aaaaaaaaaaaa"
	instrumentToken = "tok_ok_4242424242424242"
)

// harness is the API over the real use cases and the store in memory.
type harness struct {
	t       *testing.T
	api     *httpapi.API
	handler http.Handler
	svc     *app.Service
	gateway *apptest.Gateway
	logs    *syncBuffer
}

// syncBuffer is a buffer the logger and the test can share.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newHarness(t *testing.T, payments httpapi.Payments, checks ...httpapi.Check) *harness {
	t.Helper()
	h := &harness{t: t, gateway: apptest.NewGateway(), logs: &syncBuffer{}}
	logger := slog.New(slog.NewJSONHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	routes, err := domain.ParseRoutes(routing.Default)
	if err != nil {
		t.Fatal(err)
	}
	store := memstore.New(apptest.NewClock(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)))
	h.svc, err = app.New(app.Config{Store: store, Outbox: store, Gateway: h.gateway, Routes: routes, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	if payments == nil {
		payments = h.svc
	}
	verifier, err := auth.NewVerifier([]string{apiToken})
	if err != nil {
		t.Fatal(err)
	}
	h.api, err = httpapi.New(httpapi.Config{Payments: payments, Verifier: verifier, Checks: checks, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	h.handler = h.api.Handler()
	return h
}

// answer is a response, read.
type answer struct {
	status int
	header http.Header
	raw    string
	body   map[string]any
}

// code returns error.code of an error response.
func (a answer) code() string {
	e, _ := a.body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

func (a answer) field() string {
	e, _ := a.body["error"].(map[string]any)
	field, _ := e["field"].(string)
	return field
}

func (h *harness) do(r *http.Request) answer {
	h.t.Helper()
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, r)
	raw, err := io.ReadAll(rec.Body)
	if err != nil {
		h.t.Fatal(err)
	}
	a := answer{status: rec.Code, header: rec.Header(), raw: string(raw)}
	if len(raw) > 0 && strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		if err := json.Unmarshal(raw, &a.body); err != nil {
			h.t.Fatalf("the response is not JSON: %v\n%s", err, raw)
		}
	}
	return a
}

func (h *harness) get(path string) answer {
	h.t.Helper()
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.Header.Set("Authorization", "Bearer "+apiToken)
	return h.do(r)
}

// post sends a create request with the given key and body.
func (h *harness) post(key, body string) answer {
	h.t.Helper()
	return h.do(createRequest(key, body))
}

func createRequest(key, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/v1/payments", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+apiToken)
	r.Header.Set("Content-Type", "application/json")
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	return r
}

func depositBody(amount int64) string {
	return fmt.Sprintf(`{"account_id":"acc-1","direction":"DEPOSIT","amount_minor":%d,"currency":"EUR","method":"CARD","instrument_token":%q}`,
		amount, instrumentToken)
}

func withdrawalBody(amount int64) string {
	return fmt.Sprintf(`{"account_id":"acc-1","direction":"WITHDRAWAL","amount_minor":%d,"currency":"EUR","method":"CARD","instrument_token":%q}`,
		amount, instrumentToken)
}

func wantStatus(t *testing.T, a answer, status int, code string) {
	t.Helper()
	if a.status != status || a.code() != code {
		t.Fatalf("got %d %q, want %d %q\n%s", a.status, a.code(), status, code, a.raw)
	}
	if ct := a.header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type is %q, want application/json", ct)
	}
}

// --- the three endpoints -----------------------------------------------------

func TestCreateStoresThePaymentAndAnswers202(t *testing.T) {
	h := newHarness(t, nil)
	a := h.post("key-1", depositBody(1250))
	wantStatus(t, a, http.StatusAccepted, "")

	want := map[string]any{
		"account_id": "acc-1", "direction": "DEPOSIT", "amount_minor": float64(1250),
		"currency": "EUR", "method": "CARD", "state": "CREATED",
	}
	for k, v := range want {
		if a.body[k] != v {
			t.Errorf("%s is %v, want %v", k, a.body[k], v)
		}
	}
	id, _ := a.body["id"].(string)
	if _, ok := domain.NormaliseUUID(id); !ok {
		t.Errorf("id %q is not a UUID", id)
	}
	for _, k := range []string{"created_at", "updated_at"} {
		s, _ := a.body[k].(string)
		if _, err := time.Parse(app.TimeLayout, s); err != nil {
			t.Errorf("%s is %q: %v", k, s, err)
		}
	}
	if _, has := a.body["instrument_token"]; has || strings.Contains(a.raw, "4242") {
		t.Errorf("the response holds the instrument token: %s", a.raw)
	}
	if _, has := a.body["failure_code"]; has {
		t.Errorf("a payment that did not fail has a failure code: %s", a.raw)
	}
	if n := len(h.gateway.Requests()); n != 0 {
		t.Errorf("creating a payment called a provider %d times", n)
	}
}

func TestTheSameKeyAgainAnswers200WithTheSamePayment(t *testing.T) {
	h := newHarness(t, nil)
	first := h.post("key-1", depositBody(1250))
	wantStatus(t, first, http.StatusAccepted, "")

	// The same request spelled another way is the same request.
	reordered := fmt.Sprintf(`{ "instrument_token":%q, "method":"CARD", "currency":"EUR", "amount_minor":1250, "direction":"DEPOSIT", "account_id":"acc-1" }`, instrumentToken)
	for _, body := range []string{depositBody(1250), reordered} {
		again := h.post("key-1", body)
		wantStatus(t, again, http.StatusOK, "")
		if again.body["id"] != first.body["id"] {
			t.Fatalf("the repeat got payment %v, want %v", again.body["id"], first.body["id"])
		}
	}

	other := h.post("key-1", depositBody(1251))
	wantStatus(t, other, http.StatusConflict, "IDEMPOTENCY_CONFLICT")
	if other.field() != "Idempotency-Key" {
		t.Errorf("the conflict names the field %q", other.field())
	}
}

func TestGetPaymentShowsAttemptsAndHistory(t *testing.T) {
	h := newHarness(t, nil)
	id, _ := h.post("key-1", depositBody(1250)).body["id"].(string)
	if _, err := h.svc.AdvancePayment(context.Background()); err != nil {
		t.Fatal(err)
	}

	a := h.get("/v1/payments/" + id)
	wantStatus(t, a, http.StatusOK, "")
	if a.body["state"] != "PROCESSING" {
		t.Fatalf("state is %v, want PROCESSING\n%s", a.body["state"], a.raw)
	}
	attempts, _ := a.body["attempts"].([]any)
	if len(attempts) != 1 {
		t.Fatalf("got %d attempts, want 1\n%s", len(attempts), a.raw)
	}
	attempt, _ := attempts[0].(map[string]any)
	if attempt["provider"] != "alpha" || attempt["state"] != "ACCEPTED" {
		t.Errorf("the attempt is %v", attempt)
	}
	if reason, _ := attempt["routing_reason"].(string); !strings.Contains(reason, "alpha is choice 1 of 2") {
		t.Errorf("the routing reason is %q", reason)
	}
	history, _ := a.body["history"].([]any)
	if len(history) < 3 {
		t.Fatalf("the history has %d entries\n%s", len(history), a.raw)
	}
	first, _ := history[0].(map[string]any)
	if first["type"] != domain.TypeCreated {
		t.Errorf("the history starts with %v", first["type"])
	}
	if strings.Contains(a.raw, "4242") {
		t.Errorf("the response holds the instrument token: %s", a.raw)
	}

	// The id is a UUID however it is spelled.
	wantStatus(t, h.get("/v1/payments/"+strings.ToUpper(id)), http.StatusOK, "")
}

func TestGetPaymentOfANewPaymentHasEmptyListsNotNull(t *testing.T) {
	h := newHarness(t, nil)
	id, _ := h.post("key-1", depositBody(1250)).body["id"].(string)
	a := h.get("/v1/payments/" + id)
	if !strings.Contains(a.raw, `"attempts":[]`) {
		t.Errorf("attempts is not an empty list: %s", a.raw)
	}
}

func TestUnknownPaymentsAndAccountsAre404(t *testing.T) {
	h := newHarness(t, nil)
	for _, path := range []string{
		"/v1/payments/5f0f8f6e-6d7c-4e1b-9d3a-000000000000",
		"/v1/payments/not-a-uuid",
		"/v1/payments/%00",
		"/v1/accounts/nobody/balances",
		"/v1/accounts/has%20space/balances",
	} {
		wantStatus(t, h.get(path), http.StatusNotFound, "NOT_FOUND")
	}
}

func TestBalancesShowAvailableAndHeld(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()

	// A deposit that the provider confirms, then a withdrawal that holds.
	id, _ := h.post("key-1", depositBody(5000)).body["id"].(string)
	if _, err := h.svc.AdvancePayment(ctx); err != nil {
		t.Fatal(err)
	}
	details, err := h.svc.GetPayment(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	attempt, _ := domain.LiveAttempt(details.Attempts)
	result, err := h.svc.ApplyProviderEvent(ctx, app.ProviderEvent{
		EventID: "alpha:evt_1", Provider: "alpha", AttemptID: attempt.ID, PaymentID: id,
		ProviderRef: "ref-1", Status: "SUCCEEDED", AmountMinor: 5000, Currency: "EUR",
	})
	if err != nil || result.Outcome != app.EventApplied {
		t.Fatalf("the success event: %v %v", result, err)
	}
	wantStatus(t, h.post("key-2", withdrawalBody(1200)), http.StatusAccepted, "")

	a := h.get("/v1/accounts/acc-1/balances")
	wantStatus(t, a, http.StatusOK, "")
	want := `{"account_id":"acc-1","balances":[{"currency":"EUR","available_minor":3800,"held_minor":1200}]}`
	if strings.TrimSpace(a.raw) != want {
		t.Errorf("got  %s\nwant %s", a.raw, want)
	}
}

func TestWithdrawalWithoutFundsIs422AndStoresNothing(t *testing.T) {
	h := newHarness(t, nil)
	a := h.post("key-1", withdrawalBody(100))
	wantStatus(t, a, http.StatusUnprocessableEntity, "INSUFFICIENT_FUNDS")

	// Nothing was stored, so the key is free for the next try.
	wantStatus(t, h.post("key-1", depositBody(100)), http.StatusAccepted, "")
}

func TestNoRouteIs422(t *testing.T) {
	h := newHarness(t, nil)
	body := fmt.Sprintf(`{"account_id":"acc-1","direction":"DEPOSIT","amount_minor":100,"currency":"JPY","method":"EWALLET","instrument_token":%q}`, instrumentToken)
	wantStatus(t, h.post("key-1", body), http.StatusUnprocessableEntity, "NO_ROUTE")
}

// --- strict input ------------------------------------------------------------

func TestRequestsThatAreRefused(t *testing.T) {
	valid := depositBody(100)
	replace := func(old, replacement string) string {
		if !strings.Contains(valid, old) {
			panic("the valid body has no " + old)
		}
		return strings.Replace(valid, old, replacement, 1)
	}
	tests := []struct {
		name  string
		body  string
		field string
	}{
		{"empty body", ``, "body"},
		{"not JSON", `{"account_id":`, "body"},
		{"an array", `[` + valid + `]`, "body"},
		{"a string", `"hello"`, "body"},
		{"null", `null`, "body"},
		{"two objects", valid + valid, "body"},
		{"text after the object", valid + ` x`, "body"},
		{"unknown field", replace(`{`, `{"note":"x",`), "body"},
		{"key in another case", replace(`"account_id"`, `"Account_ID"`), "body"},
		{"key in upper case", replace(`"currency"`, `"CURRENCY"`), "body"},
		{"duplicate key", replace(`{`, `{"account_id":"acc-2",`), "account_id"},
		{"duplicate amount", replace(`{`, `{"amount_minor":1,`), "amount_minor"},
		{"amount as a string", replace(`100`, `"100"`), "amount_minor"},
		{"amount with a fraction", replace(`100`, `100.5`), "amount_minor"},
		{"amount with an exponent", replace(`100`, `1e2`), "amount_minor"},
		{"amount beyond int64", replace(`100`, `9223372036854775808`), "amount_minor"},
		{"amount above the largest allowed", replace(`100`, `1000000000000001`), "amount_minor"},
		{"amount zero", replace(`100`, `0`), "amount_minor"},
		{"amount negative", replace(`100`, `-100`), "amount_minor"},
		{"amount null", replace(`100`, `null`), "amount_minor"},
		{"amount missing", replace(`"amount_minor":100,`, ``), "amount_minor"},
		{"account as a number", replace(`"acc-1"`, `7`), "account_id"},
		{"account missing", replace(`"account_id":"acc-1",`, ``), "account_id"},
		{"account with a slash", replace(`acc-1`, `acc/1`), "account_id"},
		{"account with a zero byte", replace(`acc-1`, `acc\u00001`), "account_id"},
		{"direction unknown", replace(`DEPOSIT`, `REFUND`), "direction"},
		{"direction in lower case", replace(`DEPOSIT`, `deposit`), "direction"},
		{"currency in lower case", replace(`EUR`, `eur`), "currency"},
		{"currency too long", replace(`EUR`, `EURO`), "currency"},
		{"method unknown", replace(`CARD`, `CASH`), "method"},
		{"instrument token missing", replace(`,"instrument_token":"`+instrumentToken+`"`, ``), "instrument_token"},
		{"instrument token with a space", replace(instrumentToken, `tok ok 4242`), "instrument_token"},
		{"invalid UTF-8", replace(`acc-1`, "acc-\xff"), "body"},
		{"lone high surrogate", replace(`acc-1`, `acc-\ud83d`), "body"},
		{"lone low surrogate", replace(`acc-1`, `acc-\udc00`), "body"},
		{"surrogates the wrong way round", replace(`acc-1`, `acc-\udc00\ud83d`), "body"},
	}
	h := newHarness(t, nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := h.post("key-refused", tt.body)
			wantStatus(t, a, http.StatusBadRequest, "INVALID_ARGUMENT")
			if a.field() != tt.field {
				t.Errorf("the error names %q, want %q\n%s", a.field(), tt.field, a.raw)
			}
		})
	}
	// None of them was stored: the key is still free.
	wantStatus(t, h.post("key-refused", valid), http.StatusAccepted, "")
}

func TestAnUnknownFieldIsQuotedCutShortAndNotEchoedAsTheField(t *testing.T) {
	h := newHarness(t, nil)
	long := strings.Repeat("k", 500)
	a := h.post("key-1", `{"`+long+`":1}`)
	wantStatus(t, a, http.StatusBadRequest, "INVALID_ARGUMENT")
	if strings.Contains(a.raw, long) || a.field() != "body" {
		t.Errorf("the caller's key comes back whole: %s", a.raw)
	}
}

func TestAValidPairOfSurrogatesIsAccepted(t *testing.T) {
	h := newHarness(t, nil)
	// The escaped backslash before "ud83d" must not be read as an escape.
	body := strings.Replace(depositBody(100), `acc-1`, `acc-\ud83d\ude00`, 1)
	a := h.post("key-1", body)
	// The account id is refused for its characters, not the body for its escapes.
	wantStatus(t, a, http.StatusBadRequest, "INVALID_ARGUMENT")
	if a.field() != "account_id" {
		t.Errorf("the error names %q, want account_id", a.field())
	}
}

func TestIdempotencyKeyHeader(t *testing.T) {
	h := newHarness(t, nil)
	tests := []struct {
		name string
		keys []string
	}{
		{"missing", nil},
		{"empty", []string{""}},
		{"sent twice", []string{"key-a", "key-b"}},
		{"with a space", []string{"key a"}},
		{"too long", []string{strings.Repeat("k", 129)}},
		{"not ASCII", []string{"schlüssel"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := createRequest("", depositBody(100))
			for _, k := range tt.keys {
				r.Header.Add("Idempotency-Key", k)
			}
			a := h.do(r)
			wantStatus(t, a, http.StatusBadRequest, "INVALID_ARGUMENT")
			if a.field() != "Idempotency-Key" {
				t.Errorf("the error names %q", a.field())
			}
		})
	}
	wantStatus(t, h.post(strings.Repeat("k", 128), depositBody(100)), http.StatusAccepted, "")
}

func TestContentType(t *testing.T) {
	h := newHarness(t, nil)
	for i, contentType := range []string{"", "text/plain", "application/x-www-form-urlencoded", "application/json; charset", "application/jsonx"} {
		r := createRequest(fmt.Sprintf("key-%d", i), depositBody(100))
		r.Header.Set("Content-Type", contentType)
		wantStatus(t, h.do(r), http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE")
	}
	r := createRequest("key-ok", depositBody(100))
	r.Header.Set("Content-Type", "Application/JSON; charset=utf-8")
	wantStatus(t, h.do(r), http.StatusAccepted, "")
}

func TestABodyOver64KiBIs413WhereverThePaddingIs(t *testing.T) {
	h := newHarness(t, nil)
	padding := strings.Repeat(" ", 64<<10)
	bodies := map[string]string{
		"padding after":  depositBody(100) + padding,
		"padding before": padding + depositBody(100),
		"padding inside": strings.Replace(depositBody(100), `{`, `{`+padding, 1),
		"not even JSON":  strings.Repeat("x", 64<<10+1),
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			wantStatus(t, h.post("key-big", body), http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
		})
	}

	// Exactly 64 KiB is still read.
	fits := depositBody(100)
	fits += strings.Repeat(" ", 64<<10-len(fits))
	wantStatus(t, h.post("key-big", fits), http.StatusAccepted, "")
}

// --- paths, methods, tokens --------------------------------------------------

func TestUnknownPathsAndWrongMethodsAnswerInJSON(t *testing.T) {
	h := newHarness(t, nil)
	notFound := []string{"/", "/v1", "/v1/", "/v1/payments/", "/v1/payments/a/b", "/v1/accounts/acc-1",
		"/v1/accounts//balances", "/v1/accounts/a/b/balances", "/v2/payments", "/metrics", "/v1/payments/../x"}
	for _, path := range notFound {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.URL.Path = path
		r.Header.Set("Authorization", "Bearer "+apiToken)
		wantStatus(t, h.do(r), http.StatusNotFound, "NOT_FOUND")
	}

	wrong := []struct{ method, path, allow string }{
		{http.MethodGet, "/v1/payments", "POST"},
		{http.MethodPut, "/v1/payments", "POST"},
		{http.MethodDelete, "/v1/payments/5f0f8f6e-6d7c-4e1b-9d3a-000000000000", "GET"},
		{http.MethodPost, "/v1/accounts/acc-1/balances", "GET"},
		{http.MethodPost, "/healthz", "GET"},
		{http.MethodPost, "/readyz", "GET"},
	}
	for _, tt := range wrong {
		r := httptest.NewRequest(tt.method, tt.path, nil)
		r.Header.Set("Authorization", "Bearer "+apiToken)
		a := h.do(r)
		wantStatus(t, a, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
		if got := a.header.Get("Allow"); got != tt.allow {
			t.Errorf("%s %s: Allow is %q, want %q", tt.method, tt.path, got, tt.allow)
		}
	}

	r := httptest.NewRequest(http.MethodHead, "/healthz", nil)
	if a := h.do(r); a.status != http.StatusOK {
		t.Errorf("HEAD /healthz is %d", a.status)
	}
}

func TestTheAPINeedsAToken(t *testing.T) {
	h := newHarness(t, nil)
	headers := map[string]string{
		"no header":     "",
		"wrong token":   "Bearer test-token-cccccccccccc",
		"no scheme":     apiToken,
		"basic":         "Basic " + apiToken,
		"token and tab": "Bearer " + apiToken + "\t",
	}
	requests := []func() *http.Request{
		func() *http.Request { return createRequest("key-1", depositBody(100)) },
		func() *http.Request {
			return httptest.NewRequest(http.MethodGet, "/v1/payments/5f0f8f6e-6d7c-4e1b-9d3a-000000000000", nil)
		},
		func() *http.Request { return httptest.NewRequest(http.MethodGet, "/v1/accounts/acc-1/balances", nil) },
	}
	for name, header := range headers {
		for _, request := range requests {
			r := request()
			r.Header.Del("Authorization")
			if header != "" {
				r.Header.Set("Authorization", header)
			}
			a := h.do(r)
			wantStatus(t, a, http.StatusUnauthorized, "UNAUTHENTICATED")
			if a.header.Get("WWW-Authenticate") == "" {
				t.Errorf("%s: no WWW-Authenticate header", name)
			}
		}
	}
	// Nothing was stored by the refused creates.
	wantStatus(t, h.post("key-1", depositBody(100)), http.StatusAccepted, "")

	// Probes carry no token.
	for _, path := range []string{"/healthz", "/readyz"} {
		if a := h.do(httptest.NewRequest(http.MethodGet, path, nil)); a.status != http.StatusOK {
			t.Errorf("%s without a token is %d", path, a.status)
		}
	}
}

// --- error mapping -----------------------------------------------------------

// failing answers every call with one error.
type failing struct{ err error }

func (f failing) CreatePayment(context.Context, app.CreateRequest) (app.CreateResult, error) {
	return app.CreateResult{}, f.err
}

func (f failing) GetPayment(context.Context, string) (app.PaymentDetails, error) {
	return app.PaymentDetails{}, f.err
}

func (f failing) GetBalances(context.Context, string) ([]ledger.Balance, error) {
	return nil, f.err
}

func TestEveryUseCaseErrorHasItsStatus(t *testing.T) {
	secret := errors.New("dial tcp 10.1.2.3:5432: connection refused")
	tests := []struct {
		name       string
		err        error
		status     int
		code       string
		retryAfter string
	}{
		{"validation", &domain.ValidationError{Field: "currency", Reason: "must be three upper-case letters"}, 400, "INVALID_ARGUMENT", ""},
		{"wrapped validation", fmt.Errorf("create: %w", &domain.ValidationError{Field: "currency", Reason: "x"}), 400, "INVALID_ARGUMENT", ""},
		{"not found", app.ErrNotFound, 404, "NOT_FOUND", ""},
		{"wrapped not found", fmt.Errorf("get: %w", app.ErrNotFound), 404, "NOT_FOUND", ""},
		{"conflict", app.ErrIdempotencyConflict, 409, "IDEMPOTENCY_CONFLICT", ""},
		{"insufficient funds", app.ErrInsufficientFunds, 422, "INSUFFICIENT_FUNDS", ""},
		{"no route", app.ErrNoRoute, 422, "NO_ROUTE", ""},
		{"database away", fmt.Errorf("%w: %w", app.ErrUnavailable, secret), 503, "UNAVAILABLE", "1"},
		{"anything else", secret, 500, "INTERNAL", ""},
		{"a claim error that should never get here", app.ErrClaimLost, 500, "INTERNAL", ""},
		{"a cancelled request", context.Canceled, 500, "INTERNAL", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, failing{tt.err})
			answers := []answer{
				h.post("key-1", depositBody(100)),
				h.get("/v1/payments/5f0f8f6e-6d7c-4e1b-9d3a-000000000000"),
				h.get("/v1/accounts/acc-1/balances"),
			}
			for _, a := range answers {
				wantStatus(t, a, tt.status, tt.code)
				if got := a.header.Get("Retry-After"); got != tt.retryAfter {
					t.Errorf("Retry-After is %q, want %q", got, tt.retryAfter)
				}
				if strings.Contains(a.raw, "10.1.2.3") {
					t.Errorf("the response gives the cause away: %s", a.raw)
				}
			}
			if tt.status >= 500 && !strings.Contains(h.logs.String(), "10.1.2.3") && errors.Is(tt.err, secret) {
				t.Errorf("the cause is not in the log:\n%s", h.logs.String())
			}
		})
	}
}

// panicking stands for a bug in a use case.
type panicking struct{ failing }

func (panicking) GetPayment(context.Context, string) (app.PaymentDetails, error) {
	panic("a bug with a secret in it")
}

func TestAPanicIsA500AndTheServerLives(t *testing.T) {
	h := newHarness(t, panicking{})
	a := h.get("/v1/payments/5f0f8f6e-6d7c-4e1b-9d3a-000000000000")
	wantStatus(t, a, http.StatusInternalServerError, "INTERNAL")
	if strings.Contains(a.raw, "secret") {
		t.Errorf("the response holds the panic value: %s", a.raw)
	}
	if !strings.Contains(h.logs.String(), `"panic"`) {
		t.Errorf("the panic is not in the log:\n%s", h.logs.String())
	}
}

// --- probes ------------------------------------------------------------------

func TestReadinessAsksEveryCheck(t *testing.T) {
	var databaseErr, kafkaErr error
	seen := []string{}
	h := newHarness(t, nil,
		httpapi.Check{Name: "database", Ping: func(context.Context) error { seen = append(seen, "database"); return databaseErr }},
		httpapi.Check{Name: "kafka", Ping: func(context.Context) error { seen = append(seen, "kafka"); return kafkaErr }},
	)
	ready := func() answer { return h.do(httptest.NewRequest(http.MethodGet, "/readyz", nil)) }

	if a := ready(); a.status != http.StatusOK || a.body["status"] != "ready" {
		t.Fatalf("got %d %s", a.status, a.raw)
	}
	if fmt.Sprint(seen) != "[database kafka]" {
		t.Errorf("checks asked: %v", seen)
	}

	kafkaErr = errors.New("dial tcp 10.1.2.3:9092: connection refused")
	a := ready()
	if a.status != http.StatusServiceUnavailable || fmt.Sprint(a.body["failed"]) != "[kafka]" {
		t.Fatalf("got %d %s", a.status, a.raw)
	}
	if strings.Contains(a.raw, "10.1.2.3") {
		t.Errorf("the response gives the cause away: %s", a.raw)
	}
	if !strings.Contains(h.logs.String(), "10.1.2.3") {
		t.Errorf("the cause is not in the log:\n%s", h.logs.String())
	}

	databaseErr = errors.New("down")
	if a := ready(); fmt.Sprint(a.body["failed"]) != "[database kafka]" {
		t.Fatalf("got %d %s", a.status, a.raw)
	}

	// Liveness does not depend on anything.
	if a := h.do(httptest.NewRequest(http.MethodGet, "/healthz", nil)); a.status != http.StatusOK {
		t.Errorf("/healthz is %d while dependencies are down", a.status)
	}
}

func TestACheckThatHangsIsCutOff(t *testing.T) {
	h := newHarness(t, nil, httpapi.Check{Name: "slow", Ping: func(ctx context.Context) error {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 5*time.Second {
			t.Error("the check got no deadline")
		}
		return context.DeadlineExceeded
	}})
	if a := h.do(httptest.NewRequest(http.MethodGet, "/readyz", nil)); a.status != http.StatusServiceUnavailable {
		t.Errorf("got %d", a.status)
	}
}

func TestDrainingMakesTheServiceNotReady(t *testing.T) {
	asked := false
	h := newHarness(t, nil, httpapi.Check{Name: "database", Ping: func(context.Context) error { asked = true; return nil }})
	h.api.StartDraining()
	a := h.do(httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if a.status != http.StatusServiceUnavailable || a.body["status"] != "shutting down" {
		t.Fatalf("got %d %s", a.status, a.raw)
	}
	if asked {
		t.Error("a draining service still asks its dependencies")
	}
	// Requests that still arrive are served.
	wantStatus(t, h.post("key-1", depositBody(100)), http.StatusAccepted, "")
}

func TestMetricsAreServedOnlyWhenWired(t *testing.T) {
	verifier, err := auth.NewVerifier([]string{apiToken})
	if err != nil {
		t.Fatal(err)
	}
	api, err := httpapi.New(httpapi.Config{
		Payments: failing{}, Verifier: verifier,
		Metrics: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "payd_up 1\n") }),
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "payd_up 1\n" {
		t.Errorf("got %d %q", rec.Code, rec.Body.String())
	}
}

func TestNewNeedsItsParts(t *testing.T) {
	verifier, err := auth.NewVerifier([]string{apiToken})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := httpapi.New(httpapi.Config{Verifier: verifier}); err == nil {
		t.Error("an API without use cases was built")
	}
	if _, err := httpapi.New(httpapi.Config{Payments: failing{}}); err == nil {
		t.Error("an API without a verifier was built; it would be open")
	}
}

// --- logs --------------------------------------------------------------------

// logLines returns the request log lines.
func (h *harness) logLines() []map[string]any {
	h.t.Helper()
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(h.logs.String()), "\n") {
		if raw == "" {
			continue
		}
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			h.t.Fatalf("a log line is not JSON: %v\n%s", err, raw)
		}
		if line["msg"] == "http request" {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestLogLinesCarryThePaymentIDAndNoSecrets(t *testing.T) {
	h := newHarness(t, nil)
	id, _ := h.post("key-1", depositBody(1250)).body["id"].(string)
	h.post("key-1", depositBody(1250))
	h.get("/v1/payments/" + id)
	h.get("/v1/accounts/acc-1/balances")
	h.post("key-2", withdrawalBody(100))
	h.post("key-3", `{"instrument_token":"`+instrumentToken+`","secret_field":1}`)
	h.get("/v1/payments/" + instrumentToken)
	h.get("/" + instrumentToken)
	const nobody = "5f0f8f6e-6d7c-4e1b-9d3a-000000000000"
	h.get("/v1/payments/" + strings.ToUpper(nobody))
	h.get("/v1/accounts/" + instrumentToken + "!/balances")

	lines := h.logLines()
	if len(lines) != 10 {
		t.Fatalf("got %d request lines, want 10\n%s", len(lines), h.logs.String())
	}
	want := []struct {
		path   string
		status float64
		fields map[string]any
	}{
		{"/v1/payments", 202, map[string]any{"payment_id": id, "account_id": "acc-1", "replayed": false}},
		{"/v1/payments", 200, map[string]any{"payment_id": id, "replayed": true}},
		{"/v1/payments/{id}", 200, map[string]any{"payment_id": id}},
		{"/v1/accounts/{account_id}/balances", 404, map[string]any{"account_id": "acc-1"}},
		{"/v1/payments", 422, map[string]any{"account_id": "acc-1"}},
		{"/v1/payments", 400, nil},
		{"/v1/payments/{id}", 404, map[string]any{"payment_id": nil}},
		{"(unknown)", 404, nil},
		// An id that finds nothing is still logged, in its normal form.
		{"/v1/payments/{id}", 404, map[string]any{"payment_id": nobody}},
		{"/v1/accounts/{account_id}/balances", 404, map[string]any{"account_id": nil}},
	}
	for i, w := range want {
		line := lines[i]
		if line["path"] != w.path || line["status"] != w.status {
			t.Errorf("line %d is %v %v, want %s %v", i, line["path"], line["status"], w.path, w.status)
		}
		for k, v := range w.fields {
			if line[k] != v {
				t.Errorf("line %d: %s is %v, want %v", i, k, line[k], v)
			}
		}
	}

	all := h.logs.String()
	for name, secret := range map[string]string{"bearer token": apiToken, "instrument token": instrumentToken, "idempotency key": "key-1"} {
		if strings.Contains(all, secret) {
			t.Errorf("the log holds the %s:\n%s", name, all)
		}
	}
}

// A caller that fills the fields wrongly may put anything where the account
// belongs. Only a text that has the form of an account id is logged.
func TestAnAccountThatIsNotAnAccountIDStaysOutOfTheLog(t *testing.T) {
	h := newHarness(t, nil)
	const pasted = "4111 1111 1111 1111"
	a := h.post("key-1", strings.Replace(depositBody(100), `"acc-1"`, `"`+pasted+`"`, 1))
	wantStatus(t, a, http.StatusBadRequest, "INVALID_ARGUMENT")

	lines := h.logLines()
	if len(lines) != 1 {
		t.Fatalf("got %d request lines, want 1\n%s", len(lines), h.logs.String())
	}
	if got, logged := lines[0]["account_id"]; logged {
		t.Errorf("account_id %q is in the log line of a request that was refused for it", got)
	}
	if strings.Contains(h.logs.String(), pasted) {
		t.Errorf("the log holds the caller's text:\n%s", h.logs.String())
	}
}

func TestRefusedTokensAndProbesAreLoggedAtDebugOnly(t *testing.T) {
	h := newHarness(t, nil)
	r := createRequest("key-1", depositBody(100))
	r.Header.Set("Authorization", "Bearer wrong-token-0123456789")
	h.do(r)
	h.do(httptest.NewRequest(http.MethodGet, "/healthz", nil))
	h.get("/v1/accounts/nobody/balances")

	levels := []string{}
	for _, line := range h.logLines() {
		levels = append(levels, fmt.Sprint(line["level"]))
	}
	if fmt.Sprint(levels) != "[DEBUG DEBUG INFO]" {
		t.Errorf("levels are %v", levels)
	}
	if strings.Contains(h.logs.String(), "wrong-token") {
		t.Errorf("the log holds the refused token:\n%s", h.logs.String())
	}
}
