// Package metrics holds the Prometheus metrics of the payments core. The
// names and labels are the ones the architecture document lists; alerts
// and dashboards are written against them.
package metrics

import (
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

var (
	directions    = []domain.Direction{domain.Deposit, domain.Withdrawal}
	paymentStates = []domain.PaymentState{
		domain.PaymentCreated, domain.PaymentProcessing, domain.PaymentCompleted,
		domain.PaymentFailed, domain.PaymentNeedsReview,
	}
	// INITIATING is not an outcome: an attempt is counted when it leaves it.
	attemptOutcomes = []domain.AttemptState{
		domain.AttemptAccepted, domain.AttemptUnknown, domain.AttemptSucceeded, domain.AttemptFailed,
	}
	sagaSteps    = []string{app.StepRiskCheck, app.StepInitiate, app.StepStatus}
	eventResults = []string{app.EventApplied, app.EventDuplicate, app.EventContradiction, app.EventInvalid}
)

// Metrics implements app.Metrics on a registry of its own. A private
// registry keeps tests apart and exposes nothing that was not registered
// here.
type Metrics struct {
	registry        *prometheus.Registry
	payments        *prometheus.CounterVec
	attempts        *prometheus.CounterVec
	sagaStep        *prometheus.HistogramVec
	providerEvents  *prometheus.CounterVec
	outboxPending   prometheus.Gauge
	outboxOldestAge prometheus.Gauge
	needsReview     prometheus.Gauge
	ledgerImbalance *prometheus.GaugeVec
	consumeFailures prometheus.Counter
}

var _ app.Metrics = (*Metrics)(nil)

// New registers the metrics next to the Go runtime and process ones.
// Every counter and histogram series starts at zero, for the given
// providers too, so that rates and alerts work before the first payment.
//
// payd_ledger_imbalance_minor has no series until the ledger was summed
// for the first time: a zero that nobody measured would say "the books
// balance" without anyone having looked.
func New(providers ...string) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		payments: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payd_payments_total",
			Help: "Payments by the state they entered. One payment is counted once per state it passes through.",
		}, []string{"direction", "state"}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payd_attempts_total",
			Help: "Attempts at a provider by the state they entered, in lower case.",
		}, []string{"provider", "outcome"}),
		sagaStep: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "payd_saga_step_duration_seconds",
			Help: "Time spent in one call to the outside, whatever its outcome.",
			// The gateway answers in tens of milliseconds to seconds; the
			// top buckets reach past the default time limit of ten seconds.
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15},
		}, []string{"step"}),
		providerEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payd_provider_events_total",
			Help: "Consumed provider events by what became of them.",
		}, []string{"result"}),
		outboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "payd_outbox_pending",
			Help: "Payment events not yet published.",
		}),
		outboxOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "payd_outbox_oldest_age_seconds",
			Help: "Age of the oldest payment event not yet published; zero if there is none.",
		}),
		needsReview: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "payd_payments_needs_review",
			Help: "Payments that wait for a person.",
		}),
		ledgerImbalance: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "payd_ledger_imbalance_minor",
			Help: "Sum of all ledger balances of a currency, in minor units. Anything but zero means the books do not balance.",
		}, []string{"currency"}),
		consumeFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "payd_consume_failures_total",
			Help: "Failed tries to take in a provider event that were not the event's fault. The record is tried again.",
		}),
	}
	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.payments, m.attempts, m.sagaStep, m.providerEvents,
		m.outboxPending, m.outboxOldestAge, m.needsReview, m.ledgerImbalance, m.consumeFailures,
	)
	for _, d := range directions {
		for _, s := range paymentStates {
			m.payments.WithLabelValues(string(d), string(s))
		}
	}
	for _, p := range providers {
		for _, o := range attemptOutcomes {
			m.attempts.WithLabelValues(p, strings.ToLower(string(o)))
		}
	}
	for _, s := range sagaSteps {
		m.sagaStep.WithLabelValues(s)
	}
	for _, r := range eventResults {
		m.providerEvents.WithLabelValues(r)
	}
	return m
}

// PaymentState implements app.Metrics.
func (m *Metrics) PaymentState(direction domain.Direction, state domain.PaymentState) {
	m.payments.WithLabelValues(string(direction), string(state)).Inc()
}

// AttemptOutcome implements app.Metrics.
func (m *Metrics) AttemptOutcome(provider, outcome string) {
	m.attempts.WithLabelValues(provider, outcome).Inc()
}

// SagaStep implements app.Metrics.
func (m *Metrics) SagaStep(step string, d time.Duration) {
	m.sagaStep.WithLabelValues(step).Observe(d.Seconds())
}

// ProviderEvent implements app.Metrics.
func (m *Metrics) ProviderEvent(result string) {
	m.providerEvents.WithLabelValues(result).Inc()
}

// OutboxBacklog implements app.Metrics.
func (m *Metrics) OutboxBacklog(pending int64, oldestAge time.Duration) {
	m.outboxPending.Set(float64(pending))
	m.outboxOldestAge.Set(oldestAge.Seconds())
}

// NeedsReview implements app.Metrics.
func (m *Metrics) NeedsReview(count int64) { m.needsReview.Set(float64(count)) }

// LedgerImbalance implements app.Metrics.
func (m *Metrics) LedgerImbalance(currency string, sumMinor int64) {
	m.ledgerImbalance.WithLabelValues(currency).Set(float64(sumMinor))
}

// ConsumeFailure counts one failed try of the consumer:
// payd_consume_failures_total.
func (m *Metrics) ConsumeFailure() { m.consumeFailures.Inc() }

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry})
}

// Registry gives tests access to the collected values.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }
