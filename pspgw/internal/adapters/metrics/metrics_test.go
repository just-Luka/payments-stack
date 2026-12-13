package metrics_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/pspgw/internal/adapters/metrics"
)

func scrape(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	return string(body)
}

func TestEverySeriesStartsAtZero(t *testing.T) {
	text := scrape(t, metrics.New("alpha", "bravo"))
	for _, line := range []string{
		`pspgw_webhooks_total{provider="alpha",result="published"} 0`,
		`pspgw_webhooks_total{provider="alpha",result="bad_signature"} 0`,
		`pspgw_webhooks_total{provider="bravo",result="invalid"} 0`,
		`pspgw_webhooks_total{provider="bravo",result="publish_failed"} 0`,
		`pspgw_provider_requests_total{call="initiate",outcome="accepted",provider="alpha"} 0`,
		`pspgw_provider_requests_total{call="initiate",outcome="declined",provider="bravo"} 0`,
		`pspgw_provider_requests_total{call="initiate",outcome="unavailable",provider="alpha"} 0`,
		`pspgw_provider_requests_total{call="initiate",outcome="unknown",provider="alpha"} 0`,
		`pspgw_provider_requests_total{call="status",outcome="not_found",provider="alpha"} 0`,
		`pspgw_provider_requests_total{call="status",outcome="succeeded",provider="bravo"} 0`,
		`pspgw_provider_request_duration_seconds_count{call="status",provider="bravo"} 0`,
		`go_goroutines`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("the metrics do not contain %q", line)
		}
	}
	if strings.Contains(text, `outcome="accepted",provider="alpha"} 0`) && strings.Contains(text, `call="status",outcome="accepted"`) {
		t.Error("a status call has no outcome \"accepted\"")
	}
}

func TestCounting(t *testing.T) {
	m := metrics.New("alpha")
	m.Webhook("alpha", metrics.WebhookPublished)
	m.Webhook("alpha", metrics.WebhookPublished)
	m.Webhook("alpha", metrics.WebhookBadSignature)
	m.ProviderRequest("alpha", metrics.CallInitiate, metrics.OutcomeUnknown, 5*time.Second)
	text := scrape(t, m)
	for _, line := range []string{
		`pspgw_webhooks_total{provider="alpha",result="published"} 2`,
		`pspgw_webhooks_total{provider="alpha",result="bad_signature"} 1`,
		`pspgw_provider_requests_total{call="initiate",outcome="unknown",provider="alpha"} 1`,
		`pspgw_provider_request_duration_seconds_bucket{call="initiate",provider="alpha",le="5"} 1`,
		`pspgw_provider_request_duration_seconds_bucket{call="initiate",provider="alpha",le="2.5"} 0`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("the metrics do not contain %q", line)
		}
	}
}
