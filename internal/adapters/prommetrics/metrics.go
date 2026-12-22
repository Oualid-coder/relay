// Package prommetrics implements app.Metrics with Prometheus collectors.
package prommetrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"relay/internal/app"
	"relay/internal/domain"
	"relay/internal/resilience"
)

// Metrics is a Prometheus-backed app.Metrics with its own registry.
type Metrics struct {
	registry *prometheus.Registry

	requests          *prometheus.CounterVec
	rateLimited       *prometheus.CounterVec
	fraudDecisions    *prometheus.CounterVec
	verifications     *prometheus.CounterVec
	sendAttempts      *prometheus.CounterVec
	sendDuration      *prometheus.HistogramVec
	retries           *prometheus.CounterVec
	fallbacks         *prometheus.CounterVec
	breakerRejections *prometheus.CounterVec
	breakerState      *prometheus.GaugeVec
	breakerChanges    *prometheus.CounterVec
	delivered         *prometheus.CounterVec
	deliveryLatency   prometheus.Histogram
	deliveryFailures  prometheus.Counter
}

// New registers the relay collectors, plus the Go runtime and process ones.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_otp_requests_total", Help: "OTP requests accepted, by preferred channel.",
		}, []string{"channel"}),
		rateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_rate_limited_total", Help: "OTP requests rejected by the rate limiter, by scope (client or phone).",
		}, []string{"scope"}),
		fraudDecisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_fraud_decisions_total", Help: "Outcome of the fraud check on send requests, by decision and scorer.",
		}, []string{"decision", "scorer"}),
		verifications: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_otp_verifications_total", Help: "Verifications, by result.",
		}, []string{"result"}),
		sendAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_send_attempts_total", Help: "Calls to a provider, by outcome.",
		}, []string{"provider", "outcome"}),
		sendDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "relay_send_duration_seconds", Help: "Duration of a call to a provider.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 5},
		}, []string{"provider", "outcome"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_send_retries_total", Help: "Retries against the same provider.",
		}, []string{"provider"}),
		fallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_channel_fallbacks_total", Help: "Switches from one channel to the next.",
		}, []string{"from", "to"}),
		breakerRejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_breaker_rejections_total", Help: "Calls short-circuited by an open circuit breaker.",
		}, []string{"provider"}),
		breakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "relay_breaker_state", Help: "Circuit breaker state: 0 closed, 1 open, 2 half-open.",
		}, []string{"provider"}),
		breakerChanges: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_breaker_transitions_total", Help: "Circuit breaker transitions, by target state.",
		}, []string{"provider", "to"}),
		delivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_otp_delivered_total", Help: "OTPs delivered, by the channel that worked.",
		}, []string{"channel"}),
		deliveryLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "relay_delivery_latency_seconds", Help: "Time from the OTP request to its delivery (queue wait, retries and fallbacks included).",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600},
		}),
		deliveryFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_delivery_failures_total", Help: "Messages for which every channel failed (they stay queued for redelivery).",
		}),
	}
	m.registry.MustRegister(
		m.requests, m.rateLimited, m.verifications, m.sendAttempts, m.sendDuration, m.retries,
		m.fallbacks, m.breakerRejections, m.breakerState, m.breakerChanges, m.delivered,
		m.deliveryLatency, m.deliveryFailures, m.fraudDecisions,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// Handler serves the metrics in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

var _ app.Metrics = (*Metrics)(nil)

// OTPRequested implements app.Metrics.
func (m *Metrics) OTPRequested(channel domain.Channel) {
	m.requests.WithLabelValues(string(channel)).Inc()
}

// RateLimited implements app.Metrics.
func (m *Metrics) RateLimited(scope string) { m.rateLimited.WithLabelValues(scope).Inc() }

// FraudDecision implements app.Metrics.
func (m *Metrics) FraudDecision(decision app.FraudDecision, scorer string) {
	m.fraudDecisions.WithLabelValues(string(decision), scorer).Inc()
}

// Verified implements app.Metrics.
func (m *Metrics) Verified(result app.VerifyResult) {
	m.verifications.WithLabelValues(string(result)).Inc()
}

// SendAttempt implements app.Metrics.
func (m *Metrics) SendAttempt(provider, outcome string, duration time.Duration) {
	m.sendAttempts.WithLabelValues(provider, outcome).Inc()
	m.sendDuration.WithLabelValues(provider, outcome).Observe(duration.Seconds())
}

// Retry implements app.Metrics.
func (m *Metrics) Retry(provider string) { m.retries.WithLabelValues(provider).Inc() }

// Fallback implements app.Metrics.
func (m *Metrics) Fallback(from, to domain.Channel) {
	m.fallbacks.WithLabelValues(string(from), string(to)).Inc()
}

// BreakerRejected implements app.Metrics.
func (m *Metrics) BreakerRejected(provider string) {
	m.breakerRejections.WithLabelValues(provider).Inc()
}

// BreakerState implements app.Metrics.
func (m *Metrics) BreakerState(provider string, state resilience.State) {
	m.breakerState.WithLabelValues(provider).Set(float64(state))
	m.breakerChanges.WithLabelValues(provider, state.String()).Inc()
}

// Delivered implements app.Metrics.
func (m *Metrics) Delivered(channel domain.Channel, sinceRequest time.Duration) {
	m.delivered.WithLabelValues(string(channel)).Inc()
	m.deliveryLatency.Observe(sinceRequest.Seconds())
}

// DeliveryFailed implements app.Metrics.
func (m *Metrics) DeliveryFailed() { m.deliveryFailures.Inc() }
