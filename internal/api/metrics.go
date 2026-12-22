package api

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics provides Prometheus metrics for the rate limiter.
type Metrics struct {
	registry        *prometheus.Registry
	requestsTotal   *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	allowedTotal    *prometheus.CounterVec
	rejectedTotal   *prometheus.CounterVec
	remainingGauge  *prometheus.GaugeVec
}

// NewMetrics creates a new Metrics instance.
func NewMetrics(namespace string) *Metrics {
	if namespace == "" {
		namespace = "ratelimiter"
	}

	// Each instance owns its registry so several servers can run in one process.
	registry := prometheus.NewRegistry()
	factory := promauto.With(registry)

	m := &Metrics{
		registry: registry,
		requestsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "requests_total",
				Help:      "Total number of rate limit requests",
			},
			[]string{"key", "allowed"},
		),
		requestDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: namespace,
				Name:      "request_duration_seconds",
				Help:      "Histogram of rate limit request durations",
				Buckets:   []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, .5, 1},
			},
			[]string{"key"},
		),
		allowedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "allowed_total",
				Help:      "Total number of allowed requests",
			},
			[]string{"key"},
		),
		rejectedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "rejected_total",
				Help:      "Total number of rejected requests",
			},
			[]string{"key"},
		),
		remainingGauge: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "remaining",
				Help:      "Current remaining requests in rate limit window",
			},
			[]string{"key"},
		),
	}

	return m
}

// Handler serves this instance's metrics in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// RecordRequest records a rate limit request.
func (m *Metrics) RecordRequest(key string, allowed bool, duration time.Duration) {
	allowedStr := "false"
	if allowed {
		allowedStr = "true"
		m.allowedTotal.WithLabelValues(key).Inc()
	} else {
		m.rejectedTotal.WithLabelValues(key).Inc()
	}

	m.requestsTotal.WithLabelValues(key, allowedStr).Inc()
	m.requestDuration.WithLabelValues(key).Observe(duration.Seconds())
}

// SetRemaining sets the remaining gauge for a key.
func (m *Metrics) SetRemaining(key string, remaining int64) {
	m.remainingGauge.WithLabelValues(key).Set(float64(remaining))
}
