package api

import (
	"net/http"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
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
			[]string{"rule", "allowed"},
		),
		requestDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: namespace,
				Name:      "request_duration_seconds",
				Help:      "Histogram of rate limit request durations",
				Buckets:   []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, .5, 1},
			},
			[]string{"rule"},
		),
		allowedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "allowed_total",
				Help:      "Total number of allowed requests",
			},
			[]string{"rule"},
		),
		rejectedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "rejected_total",
				Help:      "Total number of rejected requests",
			},
			[]string{"rule"},
		),
	}

	return m
}

// Handler serves this instance's metrics in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ruleName returns the label for a key's requests. Keys come from callers and are
// unbounded, so labelling by key would create a new time series for each one.
func ruleName(l limiter.RateLimiter, key string) string {
	if r, ok := l.(interface{ RuleName(string) string }); ok {
		return r.RuleName(key)
	}
	return limiter.DefaultRule
}

// RecordRequest records a rate limit request against the rule that handled it.
func (m *Metrics) RecordRequest(rule string, allowed bool, duration time.Duration) {
	allowedStr := "false"
	if allowed {
		allowedStr = "true"
		m.allowedTotal.WithLabelValues(rule).Inc()
	} else {
		m.rejectedTotal.WithLabelValues(rule).Inc()
	}

	m.requestsTotal.WithLabelValues(rule, allowedStr).Inc()
	m.requestDuration.WithLabelValues(rule).Observe(duration.Seconds())
}
