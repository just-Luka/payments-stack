package webhook_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/internal/testkit/schemacheck"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/metrics"
	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/webhook"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/alpha"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/bravo"
	"github.com/just-Luka/payments-stack/pspgw/internal/provider/providertest"
	"github.com/just-Luka/payments-stack/pspsim/sim"
)

// The event contract lives at the repository root.
const eventsDir = "../../../../api/events/"

func readContract(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(eventsDir + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// record is one published record.
type record struct {
	key, value []byte
}

// fakePublisher stands in for Kafka.
type fakePublisher struct {
	mu      sync.Mutex
	records []record
	fail    int  // fail this many publishes first
	block   bool // wait for the end of the context, then fail
	allowed time.Duration
}

func (f *fakePublisher) Publish(ctx context.Context, key, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if at, ok := ctx.Deadline(); ok {
		f.allowed = time.Until(at)
	}
	if f.block {
		<-ctx.Done()
		return ctx.Err()
	}
	if f.fail > 0 {
		f.fail--
		return errors.New("kafka at 10.1.2.3:9092 is not reachable")
	}
	f.records = append(f.records, record{key: key, value: value})
	return nil
}

func (f *fakePublisher) all() []record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]record(nil), f.records...)
}

type fakeMetrics struct {
	mu     sync.Mutex
	counts map[string]int // "provider result"
}

func (m *fakeMetrics) Webhook(p, result string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil {
		m.counts = map[string]int{}
	}
	m.counts[p+" "+result]++
}

func (m *fakeMetrics) get() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int{}
	for k, v := range m.counts {
		out[k] = v
	}
	return out
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type fixture struct {
	publisher *fakePublisher
	metrics   *fakeMetrics
	api       *webhook.API
	logs      *lockedBuffer
	now       time.Time
}

// The gateway's clock in tests that sign by hand.
var receivedAt = time.Date(2026, 12, 1, 9, 15, 2, 310_000_000, time.UTC)

func providers(t *testing.T) map[string]provider.Provider {
	t.Helper()
	// The base URLs are never called: webhooks come in, nothing goes out.
	a, err := alpha.New(alpha.Config{BaseURL: "http://alpha.invalid", WebhookSecret: providertest.AlphaSecret})
	if err != nil {
		t.Fatal(err)
	}
	b, err := bravo.New(bravo.Config{BaseURL: "http://bravo.invalid", WebhookSecret: providertest.BravoSecret})
	if err != nil {
		t.Fatal(err)
	}
	return map[string]provider.Provider{a.Name(): a, b.Name(): b}
}

func newFixture(t *testing.T, change ...func(*webhook.Config)) *fixture {
	t.Helper()
	f := &fixture{publisher: &fakePublisher{}, metrics: &fakeMetrics{}, logs: &lockedBuffer{}, now: receivedAt}
	cfg := webhook.Config{
		Providers:      providers(t),
		Publisher:      f.publisher,
		PublishTimeout: 5 * time.Second,
		Metrics:        f.metrics,
		Now:            func() time.Time { return f.now },
		Logger:         slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	for _, c := range change {
		c(&cfg)
	}
	api, err := webhook.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.api = api
	return f
}

func (f *fixture) post(path string, header http.Header, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	for name, values := range header {
		req.Header[name] = values
	}
	rec := httptest.NewRecorder()
	f.api.Handler().ServeHTTP(rec, req)
	return rec
}

func signAlpha(secret, body string, at time.Time) http.Header {
	t := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(t + "." + body))
	return http.Header{"X-Alpha-Signature": {"t=" + t + ",v1=" + hex.EncodeToString(mac.Sum(nil))}}
}

func signBravo(secret, body string, at time.Time) http.Header {
	t := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(t + "\n" + body))
	return http.Header{"X-Bravo-Timestamp": {t}, "X-Bravo-Signature": {base64.StdEncoding.EncodeToString(mac.Sum(nil))}}
}

// The webhooks that the providers would send for the example events in
// api/events/examples.
const (
	alphaSucceeded = `{"id":"evt_7f3a9c21","type":"charge.succeeded","created":1796116502,` +
		`"data":{"id":"ch_000123","object":"charge","status":"succeeded","amount":25000,"currency":"eur",` +
		`"metadata":{"payment_id":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11","attempt_id":"5b0f6f0e-3d0a-4a53-9a51-0d1f0c7d9a01"},"created":1796116500}}`
	bravoFailed = `{"notificationId":"8841207","transactionId":"TX-8841207",` +
		`"merchantReference":"7f1d2a90-0c55-4e0b-b6a8-9c1e4d2f6b02","orderId":"c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22",` +
		`"type":"PAYIN","status":"KO","reasonCode":"51","amount":"1200.00","currency":"USD","occurredAt":"2026-12-02T10:40:00Z"}`
	alphaPending = `{"id":"evt_19bd44e0","type":"charge.pending","created":1796306730,` +
		`"data":{"id":"ch_000124","object":"charge","status":"pending","amount":5000,"currency":"eur",` +
		`"metadata":{"payment_id":"d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33","attempt_id":"a2c4e6f8-1b3d-4f5a-8c7e-9d0b1a2c3e03"},"created":1796306730}}`
	// The example of an event that the core must refuse: no payment id.
	alphaWithoutPayment = `{"id":"evt_5d2c8b1a","type":"charge.succeeded","created":1796313600,` +
		`"data":{"id":"","object":"charge","status":"succeeded","amount":5000,"currency":"eur",` +
		`"metadata":{"attempt_id":"b3d5f7a9-2c4e-4a6b-9d8f-0e1c2b3d4f04"},"created":1796313600}}`
)

func decode(t *testing.T, doc []byte) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var v map[string]any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("not a JSON object: %v\n%s", err, doc)
	}
	return v
}

func TestPublishedEventsEqualTheExamples(t *testing.T) {
	schema := readContract(t, "provider-event.v1.schema.json")
	tests := []struct {
		example  string
		provider string
		body     string
		sign     func(secret, body string, at time.Time) http.Header
		secret   string
		received time.Time
		key      string
	}{
		{
			"examples/provider-event.succeeded.json", "alpha", alphaSucceeded, signAlpha, providertest.AlphaSecret,
			time.Date(2026, 12, 1, 9, 15, 2, 310_000_000, time.UTC), "0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11",
		},
		{
			"examples/provider-event.failed.json", "bravo", bravoFailed, signBravo, providertest.BravoSecret,
			time.Date(2026, 12, 2, 10, 40, 0, 95_000_000, time.UTC), "c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22",
		},
		{
			"examples/provider-event.unknown-field.json", "alpha", alphaPending, signAlpha, providertest.AlphaSecret,
			time.Date(2026, 12, 3, 14, 5, 30, 210_000_000, time.UTC), "d5e7f9a1-2c4b-4d6e-8f0a-1b3c5d7e9f33",
		},
	}
	for _, tt := range tests {
		t.Run(tt.example, func(t *testing.T) {
			f := newFixture(t)
			f.now = tt.received
			rec := f.post("/webhooks/"+tt.provider, tt.sign(tt.secret, tt.body, tt.received), tt.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("answered %d %s", rec.Code, rec.Body)
			}
			records := f.publisher.all()
			if len(records) != 1 {
				t.Fatalf("published %d records, want 1", len(records))
			}
			if string(records[0].key) != tt.key {
				t.Errorf("key = %q, want the payment id %q", records[0].key, tt.key)
			}
			if err := schemacheck.Validate(schema, records[0].value); err != nil {
				t.Errorf("the event does not satisfy the schema: %v\n%s", err, records[0].value)
			}
			want := decode(t, readContract(t, tt.example))
			// The example shows a field of a later version. This version
			// does not write it.
			delete(want, "added_in_a_later_version")
			if got := decode(t, records[0].value); !reflect.DeepEqual(got, want) {
				t.Errorf("published\n%s\nwant the example\n%v", records[0].value, want)
			}
			if got := f.metrics.get(); len(got) != 1 || got[tt.provider+" published"] != 1 {
				t.Errorf("counted %v", got)
			}
		})
	}
}

func TestEventWithoutPaymentIsNotPublished(t *testing.T) {
	// The example file shows what the core must refuse. The gateway
	// never writes such an event in the first place.
	example := decode(t, readContract(t, "examples/provider-event.invalid-missing-payment.json"))
	if _, has := example["payment_id"]; has || example["event_id"] != "alpha:evt_5d2c8b1a" {
		t.Fatal("the example is not the one this test was written for")
	}
	f := newFixture(t)
	rec := f.post("/webhooks/alpha", signAlpha(providertest.AlphaSecret, alphaWithoutPayment, f.now), alphaWithoutPayment)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("answered %d, want 400", rec.Code)
	}
	if n := len(f.publisher.all()); n != 0 {
		t.Errorf("published %d records, want none", n)
	}
	if got := f.metrics.get(); len(got) != 1 || got["alpha invalid"] != 1 {
		t.Errorf("counted %v", got)
	}
}

func TestBadSignatureIs401AndNothingIsPublished(t *testing.T) {
	old := receivedAt.Add(-6 * time.Minute)
	tests := []struct {
		name     string
		provider string
		header   http.Header
		body     string
	}{
		{"alpha: no signature", "alpha", nil, alphaSucceeded},
		{"alpha: wrong secret", "alpha", signAlpha("another-secret-0123456789", alphaSucceeded, receivedAt), alphaSucceeded},
		{"alpha: bravo's secret", "alpha", signAlpha(providertest.BravoSecret, alphaSucceeded, receivedAt), alphaSucceeded},
		{"alpha: altered body", "alpha", signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt), strings.Replace(alphaSucceeded, "25000", "95000", 1)},
		{"alpha: stale", "alpha", signAlpha(providertest.AlphaSecret, alphaSucceeded, old), alphaSucceeded},
		{"alpha: from the future", "alpha", signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt.Add(6*time.Minute)), alphaSucceeded},
		{"alpha: bravo's headers", "alpha", signBravo(providertest.AlphaSecret, alphaSucceeded, receivedAt), alphaSucceeded},
		{"alpha: empty body", "alpha", signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt), ""},
		{"bravo: no signature", "bravo", nil, bravoFailed},
		{"bravo: wrong secret", "bravo", signBravo("another-secret-0123456789", bravoFailed, receivedAt), bravoFailed},
		{"bravo: altered body", "bravo", signBravo(providertest.BravoSecret, bravoFailed, receivedAt), strings.Replace(bravoFailed, `"KO"`, `"OK"`, 1)},
		{"bravo: stale", "bravo", signBravo(providertest.BravoSecret, bravoFailed, old), bravoFailed},
		{"bravo: a webhook signed for alpha's path", "bravo", signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt), alphaSucceeded},
		// The signature is checked before the body is looked at: a body
		// that is not even JSON gets the same answer.
		{"alpha: nonsense without a signature", "alpha", nil, "<html>"},
		{"bravo: nonsense with a wrong signature", "bravo", signBravo("another-secret-0123456789", "<html>", receivedAt), "<html>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			rec := f.post("/webhooks/"+tt.provider, tt.header, tt.body)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("answered %d %s, want 401", rec.Code, rec.Body)
			}
			if n := len(f.publisher.all()); n != 0 {
				t.Errorf("published %d records, want none", n)
			}
			if got := f.metrics.get(); len(got) != 1 || got[tt.provider+" bad_signature"] != 1 {
				t.Errorf("counted %v, want one bad_signature", got)
			}
			// The answer does not say which check failed.
			if got := strings.TrimSpace(rec.Body.String()); got != `{"result":"bad_signature"}` {
				t.Errorf("body = %s", got)
			}
		})
	}
}

func TestAReplayWithinTheToleranceIsPublishedAgainWithTheSameID(t *testing.T) {
	// The gateway keeps no state. A copy inside the five minutes is
	// published again; the core drops it by its event id.
	f := newFixture(t)
	header := signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt)
	for range 2 {
		if rec := f.post("/webhooks/alpha", header, alphaSucceeded); rec.Code != http.StatusOK {
			t.Fatalf("answered %d", rec.Code)
		}
		f.now = f.now.Add(4 * time.Minute)
	}
	records := f.publisher.all()
	if len(records) != 2 {
		t.Fatalf("published %d records, want 2", len(records))
	}
	first, second := decode(t, records[0].value), decode(t, records[1].value)
	if first["event_id"] != "alpha:evt_7f3a9c21" || second["event_id"] != first["event_id"] {
		t.Errorf("event ids = %v and %v", first["event_id"], second["event_id"])
	}

	// The same copy after the tolerance is refused.
	f.now = receivedAt.Add(5*time.Minute + time.Second)
	if rec := f.post("/webhooks/alpha", header, alphaSucceeded); rec.Code != http.StatusUnauthorized {
		t.Errorf("a replay after the tolerance answered %d, want 401", rec.Code)
	}
	if n := len(f.publisher.all()); n != 2 {
		t.Errorf("published %d records, want still 2", n)
	}
}

func TestSignedBodyThatIsNotUnderstoodIs400(t *testing.T) {
	tests := []struct {
		name     string
		provider string
		body     string
	}{
		{"alpha: not JSON", "alpha", "<html>"},
		{"alpha: unknown status", "alpha", strings.Replace(alphaSucceeded, `"status":"succeeded"`, `"status":"disputed"`, 1)},
		{"alpha: amount zero", "alpha", strings.Replace(alphaSucceeded, `"amount":25000`, `"amount":0`, 1)},
		{"alpha: amount as a decimal", "alpha", strings.Replace(alphaSucceeded, `"amount":25000`, `"amount":250.00`, 1)},
		{"alpha: bravo's body", "alpha", bravoFailed},
		{"bravo: amount with three decimals", "bravo", strings.Replace(bravoFailed, `"1200.00"`, `"1200.000"`, 1)},
		{"bravo: a currency without two decimals", "bravo", strings.Replace(bravoFailed, `"USD"`, `"JPY"`, 1)},
		{"bravo: order id not a UUID", "bravo", strings.Replace(bravoFailed, `c4b9a2d3-1f7e-4c08-9a6d-5e2b8f0a1d22`, `order-77`, 1)},
		{"bravo: alpha's body", "bravo", alphaSucceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			header := signAlpha(providertest.AlphaSecret, tt.body, receivedAt)
			if tt.provider == "bravo" {
				header = signBravo(providertest.BravoSecret, tt.body, receivedAt)
			}
			rec := f.post("/webhooks/"+tt.provider, header, tt.body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("answered %d %s, want 400", rec.Code, rec.Body)
			}
			if n := len(f.publisher.all()); n != 0 {
				t.Errorf("published %d records, want none", n)
			}
			if got := f.metrics.get(); len(got) != 1 || got[tt.provider+" invalid"] != 1 {
				t.Errorf("counted %v, want one invalid", got)
			}
		})
	}
}

func TestPublishFailureIs503AndNotCountedAsPublished(t *testing.T) {
	f := newFixture(t)
	f.publisher.fail = 1
	header := signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt)

	rec := f.post("/webhooks/alpha", header, alphaSucceeded)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Errorf("answered %d (Retry-After %q), want 503 with Retry-After", rec.Code, rec.Header().Get("Retry-After"))
	}
	if n := len(f.publisher.all()); n != 0 {
		t.Errorf("published %d records, want none", n)
	}
	if got := f.metrics.get(); len(got) != 1 || got["alpha publish_failed"] != 1 {
		t.Errorf("counted %v, want one publish_failed and nothing else", got)
	}
	// The cause may name hosts. It goes to the log, not to the sender.
	if strings.Contains(rec.Body.String(), "10.1.2.3") || !strings.Contains(f.logs.String(), "10.1.2.3") {
		t.Errorf("body %q; the cause belongs in the log only", rec.Body)
	}

	// The provider sends it again, and now the broker is back.
	rec = f.post("/webhooks/alpha", header, alphaSucceeded)
	if rec.Code != http.StatusOK {
		t.Errorf("the second delivery answered %d, want 200", rec.Code)
	}
	if got := f.metrics.get(); got["alpha publish_failed"] != 1 || got["alpha published"] != 1 {
		t.Errorf("counted %v", got)
	}
}

func TestPublishWaitIsBoundedAndSurvivesAnImpatientSender(t *testing.T) {
	f := newFixture(t, func(c *webhook.Config) { c.PublishTimeout = 100 * time.Millisecond })
	f.publisher.block = true

	// The sender has already hung up when the webhook is handled.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/webhooks/alpha", strings.NewReader(alphaSucceeded)).WithContext(ctx)
	req.Header = signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt)
	rec := httptest.NewRecorder()
	start := time.Now()
	f.api.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("answered %d, want 503", rec.Code)
	}
	if waited := time.Since(start); waited < 80*time.Millisecond || waited > 5*time.Second {
		t.Errorf("waited %v for the broker, want about the publish timeout of 100ms", waited)
	}
	if f.publisher.allowed <= 0 || f.publisher.allowed > 100*time.Millisecond {
		t.Errorf("the publish was allowed %v, want at most 100ms", f.publisher.allowed)
	}
}

func TestUnknownProviderIs404AndNotCounted(t *testing.T) {
	f := newFixture(t)
	for _, path := range []string{"/webhooks/charlie", "/webhooks/ALPHA", "/webhooks/alpha%2F..%2Fbravo"} {
		if rec := f.post(path, signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt), alphaSucceeded); rec.Code != http.StatusNotFound {
			t.Errorf("%s answered %d, want 404", path, rec.Code)
		}
	}
	if got := f.metrics.get(); len(got) != 0 {
		t.Errorf("counted %v, want nothing: the label would be the sender's text", got)
	}
	if n := len(f.publisher.all()); n != 0 {
		t.Errorf("published %d records", n)
	}
}

func TestRoutes(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/webhooks/alpha", http.StatusMethodNotAllowed},
		{http.MethodPut, "/webhooks/alpha", http.StatusMethodNotAllowed},
		{http.MethodPost, "/webhooks", http.StatusNotFound},
		{http.MethodPost, "/webhooks/alpha/extra", http.StatusNotFound},
		{http.MethodPost, "/healthz", http.StatusMethodNotAllowed},
		{http.MethodGet, "/healthz", http.StatusOK},
		{http.MethodGet, "/readyz", http.StatusOK},
		{http.MethodGet, "/", http.StatusNotFound},
		{http.MethodGet, "/metrics", http.StatusNotFound}, // no metrics handler in this fixture
	}
	for _, tt := range tests {
		rec := httptest.NewRecorder()
		f.api.Handler().ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, nil))
		if rec.Code != tt.want {
			t.Errorf("%s %s answered %d, want %d", tt.method, tt.path, rec.Code, tt.want)
		}
	}
}

func TestBodyCap(t *testing.T) {
	f := newFixture(t)
	// A body just under the cap is read and judged by its signature.
	under := strings.Repeat(" ", 64<<10-len(alphaSucceeded)) + alphaSucceeded
	if rec := f.post("/webhooks/alpha", signAlpha(providertest.AlphaSecret, under, receivedAt), under); rec.Code != http.StatusOK {
		t.Errorf("a body of exactly the cap answered %d %s, want 200", rec.Code, rec.Body)
	}
	// One byte more is refused, even with a signature that would match.
	over := " " + under
	rec := f.post("/webhooks/alpha", signAlpha(providertest.AlphaSecret, over, receivedAt), over)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("a body over the cap answered %d, want 413", rec.Code)
	}
	// Not verified, so counted with the bad signatures: "invalid" is for
	// what the provider signed.
	if got := f.metrics.get(); len(got) != 2 || got["alpha bad_signature"] != 1 || got["alpha published"] != 1 {
		t.Errorf("counted %v", got)
	}
	if logs := f.logs.String(); strings.Contains(logs, "WARN") || strings.Contains(logs, "ERROR") {
		t.Errorf("a sender without a valid signature wrote to the log above debug:\n%s", logs)
	}
	if n := len(f.publisher.all()); n != 1 {
		t.Errorf("published %d records, want 1", n)
	}
}

func TestReadiness(t *testing.T) {
	kafkaErr := errors.New("dial 10.1.2.3:9092: refused")
	var kafka error
	var allowed time.Duration
	f := newFixture(t, func(c *webhook.Config) {
		c.Checks = []webhook.Check{{Name: "kafka", Ping: func(ctx context.Context) error {
			if at, ok := ctx.Deadline(); ok {
				allowed = time.Until(at)
			}
			return kafka
		}}}
	})
	get := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		f.api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return rec
	}

	if rec := get(); rec.Code != http.StatusOK {
		t.Errorf("ready: answered %d", rec.Code)
	}
	if allowed <= 0 || allowed > 2*time.Second {
		t.Errorf("the check was allowed %v, want at most 2s", allowed)
	}

	kafka = kafkaErr
	rec := get()
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"failed":["kafka"]`) {
		t.Errorf("kafka down: answered %d %s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "10.1.2.3") || !strings.Contains(f.logs.String(), "10.1.2.3") {
		t.Error("the cause belongs in the log only")
	}

	kafka = nil
	f.api.StartDraining()
	if rec := get(); rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "draining") {
		t.Errorf("draining: answered %d %s", rec.Code, rec.Body)
	}
	// Liveness does not change, and webhooks in flight are still served.
	rec = httptest.NewRecorder()
	f.api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("healthz while draining answered %d", rec.Code)
	}
	if rec := f.post("/webhooks/alpha", signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt), alphaSucceeded); rec.Code != http.StatusOK {
		t.Errorf("a webhook while draining answered %d", rec.Code)
	}
}

func TestMetricsEndpointCountsEveryOutcome(t *testing.T) {
	meter := metrics.New("alpha", "bravo")
	f := newFixture(t, func(c *webhook.Config) {
		c.Metrics = meter
		c.MetricsHandler = meter.Handler()
	})
	f.post("/webhooks/alpha", signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt), alphaSucceeded)
	f.post("/webhooks/alpha", nil, alphaSucceeded)
	f.post("/webhooks/bravo", signBravo(providertest.BravoSecret, "{}", receivedAt), "{}")
	f.publisher.fail = 1
	f.post("/webhooks/bravo", signBravo(providertest.BravoSecret, bravoFailed, receivedAt), bravoFailed)

	rec := httptest.NewRecorder()
	f.api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	for _, line := range []string{
		`pspgw_webhooks_total{provider="alpha",result="published"} 1`,
		`pspgw_webhooks_total{provider="alpha",result="bad_signature"} 1`,
		`pspgw_webhooks_total{provider="alpha",result="invalid"} 0`,
		`pspgw_webhooks_total{provider="bravo",result="invalid"} 1`,
		`pspgw_webhooks_total{provider="bravo",result="publish_failed"} 1`,
		`pspgw_webhooks_total{provider="bravo",result="published"} 0`,
	} {
		if !strings.Contains(string(body), line) {
			t.Errorf("/metrics does not contain %q", line)
		}
	}
}

func TestLogsHoldNoSecretsAndNoBodies(t *testing.T) {
	f := newFixture(t)
	f.post("/webhooks/alpha", signAlpha(providertest.AlphaSecret, alphaSucceeded, receivedAt), alphaSucceeded)
	f.post("/webhooks/alpha", signAlpha("another-secret-0123456789", alphaSucceeded, receivedAt), alphaSucceeded)
	f.post("/webhooks/bravo", signBravo(providertest.BravoSecret, "{}", receivedAt), "{}")
	logs := f.logs.String()
	for _, secret := range []string{providertest.AlphaSecret, providertest.BravoSecret, "v1=", "charge.succeeded"} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log contains %q:\n%s", secret, logs)
		}
	}
	if !strings.Contains(logs, `"event_id":"alpha:evt_7f3a9c21"`) || !strings.Contains(logs, `"payment_id":"0e1b7c1c-6a3e-4b56-8f4e-2f5a0f3b7c11"`) {
		t.Errorf("the log does not name the published event:\n%s", logs)
	}
	// Bad signatures are logged at debug only: anyone can send those.
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		if strings.Contains(line, "bad signature") && !strings.Contains(line, `"level":"DEBUG"`) {
			t.Errorf("a bad signature is logged above debug: %s", line)
		}
	}
}

func TestNewChecksItsConfiguration(t *testing.T) {
	for name, cfg := range map[string]webhook.Config{
		"no providers": {Publisher: &fakePublisher{}, PublishTimeout: time.Second},
		"no publisher": {Providers: providers(t), PublishTimeout: time.Second},
		"no timeout":   {Providers: providers(t), Publisher: &fakePublisher{}},
	} {
		if _, err := webhook.New(cfg); err == nil {
			t.Errorf("%s: New() = nil error", name)
		}
	}
}

// Every scenario of the simulator, for both providers, through the real
// HTTP handler: what is published must satisfy the event schema.
func TestSimulatorWebhooksBecomeValidEvents(t *testing.T) {
	schema := readContract(t, "provider-event.v1.schema.json")
	publisher := &fakePublisher{}
	meter := &fakeMetrics{}

	s, err := sim.Start(sim.Config{AlphaSecret: providertest.AlphaSecret, BravoSecret: providertest.BravoSecret, StepDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a, err := alpha.New(alpha.Config{BaseURL: s.AlphaURL(), WebhookSecret: providertest.AlphaSecret})
	if err != nil {
		t.Fatal(err)
	}
	b, err := bravo.New(bravo.Config{BaseURL: s.BravoURL(), WebhookSecret: providertest.BravoSecret})
	if err != nil {
		t.Fatal(err)
	}
	api, err := webhook.New(webhook.Config{
		Providers:      map[string]provider.Provider{"alpha": a, "bravo": b},
		Publisher:      publisher,
		PublishTimeout: 5 * time.Second,
		Metrics:        meter,
	})
	if err != nil {
		t.Fatal(err)
	}
	gateway := httptest.NewServer(api.Handler())
	defer gateway.Close()
	s.SetWebhookURL(gateway.URL + "/webhooks")

	// Webhooks per scenario, as the architecture document lists them.
	// Alpha sends none for the two scenarios it refuses.
	scenarios := []struct {
		token        string
		alpha, bravo []string
	}{
		{sim.TokenOK, []string{"SUCCEEDED"}, []string{"SUCCEEDED"}},
		{sim.TokenDecline, nil, nil},
		{sim.TokenUnsupported, nil, []string{"SUCCEEDED"}},
		{sim.TokenDown, nil, []string{"SUCCEEDED"}},
		{sim.TokenDup, []string{"SUCCEEDED", "SUCCEEDED", "SUCCEEDED"}, []string{"SUCCEEDED", "SUCCEEDED", "SUCCEEDED"}},
		{sim.TokenOrder, []string{"SUCCEEDED", "PENDING"}, []string{"SUCCEEDED", "PENDING"}},
		{sim.TokenLateFail, []string{"SUCCEEDED", "FAILED"}, []string{"SUCCEEDED", "FAILED"}},
		{sim.TokenSilent, nil, nil},
		{sim.TokenStuck, nil, nil},
		{sim.TokenAmount, []string{"SUCCEEDED"}, []string{"SUCCEEDED"}},
	}
	type attempt struct {
		provider string
		token    string
		want     []string
		amount   int64
	}
	attempts := map[string]attempt{} // by attempt id
	n := 0
	for _, sc := range scenarios {
		for _, p := range []provider.Provider{a, b} {
			n++
			req := providertest.Request(sc.token)
			req.AttemptID = fmt.Sprintf("5b0f6f0e-3d0a-4a53-9a51-%012d", n)
			req.PaymentID = fmt.Sprintf("0e1b7c1c-6a3e-4b56-8f4e-%012d", n)
			want := sc.alpha
			if p.Name() == "bravo" {
				want = sc.bravo
			}
			attempts[req.AttemptID] = attempt{provider: p.Name(), token: sc.token, want: want, amount: req.AmountMinor}
			// Errors are part of some scenarios; the adapters' own tests
			// check them.
			_, _ = p.Initiate(context.Background(), req)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}

	got := map[string][]map[string]any{} // by attempt id, in the order of publishing
	for _, r := range publisher.all() {
		if err := schemacheck.Validate(schema, r.value); err != nil {
			t.Errorf("an event does not satisfy the schema: %v\n%s", err, r.value)
			continue
		}
		e := decode(t, r.value)
		if string(r.key) != e["payment_id"] {
			t.Errorf("key %q is not the payment id of %s", r.key, r.value)
		}
		id, _ := e["attempt_id"].(string)
		got[id] = append(got[id], e)
	}
	total := 0
	for id, at := range attempts {
		events := got[id]
		total += len(at.want)
		if len(events) != len(at.want) {
			t.Errorf("%s %s: published %d events, want %d", at.provider, at.token, len(events), len(at.want))
			continue
		}
		ids := map[any]bool{}
		for i, e := range events {
			ids[e["event_id"]] = true
			if e["status"] != at.want[i] || e["provider"] != at.provider || !strings.HasPrefix(e["event_id"].(string), at.provider+":") {
				t.Errorf("%s %s: event %d = %v, want status %s", at.provider, at.token, i, e, at.want[i])
			}
			wantAmount := json.Number(strconv.FormatInt(at.amount, 10))
			if at.token == sim.TokenAmount {
				wantAmount = json.Number(strconv.FormatInt(at.amount+1, 10))
			}
			if e["amount_minor"] != wantAmount || e["currency"] != "EUR" {
				t.Errorf("%s %s: event %d has %v %v, want %s EUR", at.provider, at.token, i, e["amount_minor"], e["currency"], wantAmount)
			}
			_, hasCode := e["failure_code"]
			if hasCode != (at.want[i] == "FAILED") {
				t.Errorf("%s %s: event %d: failure_code present = %v", at.provider, at.token, i, hasCode)
			}
		}
		wantIDs := len(at.want)
		if at.token == sim.TokenDup {
			wantIDs = 1 // a redelivery has the same id
		}
		if len(ids) != wantIDs {
			t.Errorf("%s %s: %d distinct event ids, want %d", at.provider, at.token, len(ids), wantIDs)
		}
	}
	if counts := meter.get(); counts["alpha published"]+counts["bravo published"] != total || len(counts) != 2 {
		t.Errorf("counted %v, want %d published and nothing else", counts, total)
	}
}

// The simulator sends a webhook again while the gateway answers 503, and
// the event that is published in the end has the id of the first try.
func TestSimulatorRetriesUntilPublished(t *testing.T) {
	publisher := &fakePublisher{fail: 3}
	meter := &fakeMetrics{}
	s, err := sim.Start(sim.Config{
		AlphaSecret: providertest.AlphaSecret, BravoSecret: providertest.BravoSecret,
		StepDelay: time.Millisecond, WebhookBackoff: time.Millisecond, WebhookBackoffMax: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b, err := bravo.New(bravo.Config{BaseURL: s.BravoURL(), WebhookSecret: providertest.BravoSecret})
	if err != nil {
		t.Fatal(err)
	}
	api, err := webhook.New(webhook.Config{
		Providers:      map[string]provider.Provider{"bravo": b},
		Publisher:      publisher,
		PublishTimeout: time.Second,
		Metrics:        meter,
	})
	if err != nil {
		t.Fatal(err)
	}
	gateway := httptest.NewServer(api.Handler())
	defer gateway.Close()
	s.SetWebhookURL(gateway.URL + "/webhooks")

	if _, err := b.Initiate(context.Background(), providertest.Request(sim.TokenOK)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}

	deliveries := s.Deliveries()
	if len(deliveries) != 4 {
		t.Fatalf("the simulator tried %d times, want 4", len(deliveries))
	}
	for i, d := range deliveries {
		want := http.StatusServiceUnavailable
		if i == 3 {
			want = http.StatusOK
		}
		if d.HTTPStatus != want || d.EventID != deliveries[0].EventID {
			t.Errorf("try %d: status %d for event %s, want %d for event %s", i+1, d.HTTPStatus, d.EventID, want, deliveries[0].EventID)
		}
	}
	records := publisher.all()
	if len(records) != 1 {
		t.Fatalf("published %d records, want 1", len(records))
	}
	if id := decode(t, records[0].value)["event_id"]; id != "bravo:"+deliveries[0].EventID {
		t.Errorf("published event id %v, want bravo:%s", id, deliveries[0].EventID)
	}
	if counts := meter.get(); counts["bravo publish_failed"] != 3 || counts["bravo published"] != 1 {
		t.Errorf("counted %v", counts)
	}
}
