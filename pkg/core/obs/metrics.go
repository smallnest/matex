package obs

import (
	"errors"
	"fmt"
	"net/http"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics groups the framework-level Prometheus metrics.
type Metrics struct {
	registry     *prometheus.Registry
	HTTPDuration *prometheus.HistogramVec
	HTTPRequests *prometheus.CounterVec

	mu     sync.Mutex
	custom map[string]prometheus.Collector
}

// NewMetrics creates a registry with Go/process collectors plus the
// framework HTTP metrics.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	m := &Metrics{
		registry: reg,
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_server_request_duration_seconds",
			Help:    "HTTP request duration by route/method/code.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}, []string{"route", "method", "code"}),
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_server_requests_total",
			Help: "HTTP requests by route/method/code.",
		}, []string{"route", "method", "code"}),
		custom: make(map[string]prometheus.Collector),
	}
	reg.MustRegister(m.HTTPDuration, m.HTTPRequests)
	return m
}

// Registry exposes the underlying registry (for custom metrics).
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// Handler returns the /metrics HTTP handler.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Counter creates and registers a custom counter (safe under concurrent declarations).
func (m *Metrics) Counter(name, help string, labels ...string) *prometheus.CounterVec {
	return declareMetric(m, name, func() *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	})
}

// Gauge creates and registers a custom gauge.
func (m *Metrics) Gauge(name, help string, labels ...string) *prometheus.GaugeVec {
	return declareMetric(m, name, func() *prometheus.GaugeVec {
		return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, labels)
	})
}

// Histogram creates and registers a custom histogram (empty buckets means DefBuckets).
func (m *Metrics) Histogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	if len(buckets) == 0 {
		buckets = prometheus.DefBuckets
	}
	return declareMetric(m, name, func() *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, labels)
	})
}

func declareMetric[T prometheus.Collector](m *Metrics, name string, build func() T) T {
	m.mu.Lock()
	defer m.mu.Unlock()
	if prev, ok := m.custom[name]; ok {
		if existing, ok := prev.(T); ok {
			return existing
		}
		panic(fmt.Sprintf("obs: metric %q already registered as a different type", name))
	}
	c := build()
	if err := m.registry.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(T); ok {
				m.custom[name] = existing
				return existing
			}
			panic(fmt.Sprintf("obs: metric %q already registered as a different type", name))
		}
		panic(err)
	}
	m.custom[name] = c
	return c
}
