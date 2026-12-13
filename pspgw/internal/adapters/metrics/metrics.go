// Package metrics holds the gateway's Prometheus metrics.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Results of a webhook, the values of the label "result".
const (
	WebhookPublished     = "published"
	WebhookBadSignature  = "bad_signature"
	WebhookInvalid       = "invalid"
	WebhookPublishFailed = "publish_failed"
)

// Calls to a provider, the values of the label "call".
const (
	CallInitiate = "initiate"
	CallStatus   = "status"
)

// Outcomes of a call to a provider, the values of the label "outcome".
// The first two belong to initiate, the next four to status; the last two
// are the calls that got no usable answer.
const (
	OutcomeAccepted    = "accepted"
	OutcomeDeclined    = "declined"
	OutcomeNotFound    = "not_found"
	OutcomePending     = "pending"
	OutcomeSucceeded   = "succeeded"
	OutcomeFailed      = "failed"
	OutcomeUnavailable = "unavailable"
	OutcomeUnknown     = "unknown"
)

var (
	webhookResults   = []string{WebhookPublished, WebhookBadSignature, WebhookInvalid, WebhookPublishFailed}
	initiateOutcomes = []string{OutcomeAccepted, OutcomeDeclined, OutcomeUnavailable, OutcomeUnknown}
	statusOutcomes   = []string{OutcomeNotFound, OutcomePending, OutcomeSucceeded, OutcomeFailed, OutcomeUnavailable, OutcomeUnknown}
)

// Metrics holds the gateway's own registry. A private registry keeps
// tests apart and exposes nothing that was not registered here.
type Metrics struct {
	registry *prometheus.Registry
	webhooks *prometheus.CounterVec
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// New registers the gateway's metrics next to the Go runtime and process
// ones. Every series of the given providers starts at zero, so that rates
// and alerts work before the first webhook or call.
func New(providers ...string) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		webhooks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pspgw_webhooks_total",
			Help: "Provider webhooks by what became of them.",
		}, []string{"provider", "result"}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pspgw_provider_requests_total",
			Help: "Calls to a provider by outcome.",
		}, []string{"provider", "call", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "pspgw_provider_request_duration_seconds",
			Help: "Time spent in one call to a provider, whatever its outcome.",
			// Providers answer in tens of milliseconds to seconds; the top
			// buckets reach past the default time limit of five seconds.
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"provider", "call"}),
	}
	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.webhooks, m.requests, m.duration,
	)
	for _, p := range providers {
		for _, result := range webhookResults {
			m.webhooks.WithLabelValues(p, result)
		}
		for _, outcome := range initiateOutcomes {
			m.requests.WithLabelValues(p, CallInitiate, outcome)
		}
		for _, outcome := range statusOutcomes {
			m.requests.WithLabelValues(p, CallStatus, outcome)
		}
		m.duration.WithLabelValues(p, CallInitiate)
		m.duration.WithLabelValues(p, CallStatus)
	}
	return m
}

// Webhook counts one webhook of a known provider.
func (m *Metrics) Webhook(provider, result string) {
	m.webhooks.WithLabelValues(provider, result).Inc()
}

// ProviderRequest counts one call to a provider and records how long it took.
func (m *Metrics) ProviderRequest(provider, call, outcome string, d time.Duration) {
	m.requests.WithLabelValues(provider, call, outcome).Inc()
	m.duration.WithLabelValues(provider, call).Observe(d.Seconds())
}

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry})
}

// Registry gives tests access to the collected values.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }
