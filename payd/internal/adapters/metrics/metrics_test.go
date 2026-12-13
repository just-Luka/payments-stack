package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

// series gathers the registry into "name{label="value",...}" → value, for
// the service's own metrics. Histograms are listed by their sample count.
func series(t *testing.T, m *Metrics) map[string]float64 {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	out := make(map[string]float64)
	for _, f := range families {
		if !strings.HasPrefix(f.GetName(), "payd_") {
			continue
		}
		for _, metric := range f.GetMetric() {
			var labels []string
			for _, l := range metric.GetLabel() {
				labels = append(labels, l.GetName()+`="`+l.GetValue()+`"`)
			}
			key := f.GetName() + "{" + strings.Join(labels, ",") + "}"
			switch {
			case metric.GetCounter() != nil:
				out[key] = metric.GetCounter().GetValue()
			case metric.GetGauge() != nil:
				out[key] = metric.GetGauge().GetValue()
			case metric.GetHistogram() != nil:
				out[key] = float64(metric.GetHistogram().GetSampleCount())
			default:
				t.Fatalf("%s has an unexpected type", key)
			}
		}
	}
	return out
}

// The names and labels are a contract with the alerts and the dashboard.
// This is the whole list, at zero, before anything happened.
func TestTheSeriesThatExistAtStart(t *testing.T) {
	got := series(t, New("alpha", "bravo"))
	var want []string
	for _, d := range []string{"DEPOSIT", "WITHDRAWAL"} {
		for _, s := range []string{"CREATED", "PROCESSING", "COMPLETED", "FAILED", "NEEDS_REVIEW"} {
			want = append(want, `payd_payments_total{direction="`+d+`",state="`+s+`"}`)
		}
	}
	for _, p := range []string{"alpha", "bravo"} {
		for _, o := range []string{"accepted", "unknown", "succeeded", "failed"} {
			want = append(want, `payd_attempts_total{outcome="`+o+`",provider="`+p+`"}`)
		}
	}
	for _, s := range []string{"risk_check", "initiate", "status"} {
		want = append(want, `payd_saga_step_duration_seconds{step="`+s+`"}`)
	}
	for _, r := range []string{"applied", "duplicate", "contradiction", "invalid"} {
		want = append(want, `payd_provider_events_total{result="`+r+`"}`)
	}
	want = append(want, "payd_outbox_pending{}", "payd_outbox_oldest_age_seconds{}",
		"payd_payments_needs_review{}", "payd_consume_failures_total{}")

	var names []string
	for name, value := range got {
		names = append(names, name)
		if value != 0 {
			t.Errorf("%s starts at %v", name, value)
		}
	}
	slices.Sort(names)
	slices.Sort(want)
	if !slices.Equal(names, want) {
		t.Fatalf("series at start:\n got %s\nwant %s", strings.Join(names, "\n     "), strings.Join(want, "\n     "))
	}
}

func TestEveryMethodMovesItsSeries(t *testing.T) {
	m := New("alpha")
	m.PaymentState(domain.Withdrawal, domain.PaymentNeedsReview)
	m.PaymentState(domain.Withdrawal, domain.PaymentNeedsReview)
	m.AttemptOutcome("alpha", "succeeded")
	m.AttemptOutcome("charlie", "failed") // a provider nobody announced
	m.SagaStep(app.StepInitiate, 30*time.Millisecond)
	m.ProviderEvent(app.EventContradiction)
	m.OutboxBacklog(7, 90*time.Second)
	m.NeedsReview(3)
	m.LedgerImbalance("EUR", 0)
	m.LedgerImbalance("USD", -5)
	m.ConsumeFailure()

	got := series(t, m)
	for name, want := range map[string]float64{
		`payd_payments_total{direction="WITHDRAWAL",state="NEEDS_REVIEW"}`: 2,
		`payd_payments_total{direction="DEPOSIT",state="NEEDS_REVIEW"}`:    0,
		`payd_attempts_total{outcome="succeeded",provider="alpha"}`:        1,
		`payd_attempts_total{outcome="failed",provider="charlie"}`:         1,
		`payd_saga_step_duration_seconds{step="initiate"}`:                 1,
		`payd_saga_step_duration_seconds{step="status"}`:                   0,
		`payd_provider_events_total{result="contradiction"}`:               1,
		`payd_outbox_pending{}`:                                            7,
		`payd_outbox_oldest_age_seconds{}`:                                 90,
		`payd_payments_needs_review{}`:                                     3,
		`payd_ledger_imbalance_minor{currency="EUR"}`:                      0,
		`payd_ledger_imbalance_minor{currency="USD"}`:                      -5,
		`payd_consume_failures_total{}`:                                    1,
	} {
		value, ok := got[name]
		if !ok || value != want {
			t.Errorf("%s = %v (present: %v), want %v", name, value, ok, want)
		}
	}
}

func TestHandlerServesTheTextFormat(t *testing.T) {
	m := New("alpha")
	m.ConsumeFailure()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	for _, line := range []string{
		"payd_consume_failures_total 1",
		"# TYPE payd_saga_step_duration_seconds histogram",
		"# TYPE payd_payments_needs_review gauge",
		"go_goroutines",
	} {
		if !strings.Contains(string(body), line) {
			t.Errorf("the output lacks %q", line)
		}
	}
}
