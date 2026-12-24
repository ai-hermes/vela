// Package metrics exposes the obo-proxy Prometheus counters on /metrics.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics wraps a dedicated Prometheus registry so the sample never pollutes a
// shared default registry.
type Metrics struct {
	registry  *prometheus.Registry
	exchanges *prometheus.CounterVec
}

// New creates the metrics registry and registers the exchange counter.
func New() *Metrics {
	m := &Metrics{registry: prometheus.NewRegistry()}
	m.exchanges = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "obo_exchanges_total",
		Help: "Total token exchanges, labeled by provider and low-cardinality result.",
	}, []string{"provider", "result"})
	m.registry.MustRegister(m.exchanges)
	return m
}

// ObserveExchange increments the exchange counter for provider/result.
func (m *Metrics) ObserveExchange(provider, result string) {
	m.exchanges.WithLabelValues(provider, result).Inc()
}

// Handler serves the sample's metrics in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
