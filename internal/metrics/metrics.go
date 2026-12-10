// Package metrics exposes RaylTunnel Prometheus metrics from a private registry.
package metrics

import (
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the RaylTunnel collectors and the HTTP exposition handler.
type Metrics struct {
	reg *prometheus.Registry

	requests      *prometheus.CounterVec
	duration      *prometheus.HistogramVec
	requestBytes  *prometheus.CounterVec
	responseBytes *prometheus.CounterVec
	blocked       *prometheus.CounterVec
	streamErrors  prometheus.Counter
	tunnelsActive prometheus.Gauge
	wsConnections prometheus.Counter

	totalRequests atomic.Uint64
}

// New creates a Metrics backed by its own registry (never the default one).
func New() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rayltunnel_requests_total", Help: "Total proxied HTTP requests.",
		}, []string{"tunnel", "route", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "rayltunnel_request_duration_seconds", Help: "Proxied request duration.",
			Buckets: prometheus.DefBuckets,
		}, []string{"tunnel", "route"}),
		requestBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rayltunnel_request_bytes_total", Help: "Request body bytes forwarded.",
		}, []string{"tunnel"}),
		responseBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rayltunnel_response_bytes_total", Help: "Response body bytes returned.",
		}, []string{"tunnel"}),
		blocked: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rayltunnel_blocked_total", Help: "Requests blocked by policy.",
		}, []string{"reason"}),
		streamErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "rayltunnel_stream_errors_total", Help: "Client stream errors.",
		}),
		tunnelsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "rayltunnel_tunnels_active", Help: "Currently registered tunnels.",
		}),
		wsConnections: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "rayltunnel_ws_connections_total", Help: "Accepted WebSocket connections.",
		}),
	}
	m.reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.requests, m.duration, m.requestBytes, m.responseBytes,
		m.blocked, m.streamErrors, m.tunnelsActive, m.wsConnections,
	)
	return m
}

// Handler serves the /metrics endpoint for this private registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

// IncRequest counts a proxied request with status only (unlabeled fallback).
func (m *Metrics) IncRequest(status string) {
	m.IncRequestWithLabels("", "", status)
}

// IncRequestWithLabels counts a request with tunnel and route labels.
func (m *Metrics) IncRequestWithLabels(tunnelID, route, status string) {
	m.requests.WithLabelValues(tunnelID, route, status).Inc()
	m.totalRequests.Add(1)
}

// TotalRequests returns the process-local request count for the status API.
func (m *Metrics) TotalRequests() uint64 {
	return m.totalRequests.Load()
}

// ObserveDuration records a request duration without labels.
func (m *Metrics) ObserveDuration(d time.Duration) {
	m.ObserveDurationWithLabels("", "", d)
}

// ObserveDurationWithLabels records a labeled request duration.
func (m *Metrics) ObserveDurationWithLabels(tunnelID, route string, d time.Duration) {
	m.duration.WithLabelValues(tunnelID, route).Observe(d.Seconds())
}

// AddBytes records transferred bytes without labels.
func (m *Metrics) AddBytes(dir string, n int64) {
	m.AddBytesWithLabels("", dir, n)
}

// AddBytesWithLabels records transferred bytes with a tunnel label.
func (m *Metrics) AddBytesWithLabels(tunnelID, dir string, n int64) {
	c := m.requestBytes
	if dir == "response" {
		c = m.responseBytes
	}
	c.WithLabelValues(tunnelID).Add(float64(n))
}

// IncBlocked counts a request blocked for the given reason.
func (m *Metrics) IncBlocked(reason string) {
	m.blocked.WithLabelValues(reason).Inc()
}

// IncStreamErrors counts a client-reported stream error.
func (m *Metrics) IncStreamErrors() {
	m.streamErrors.Inc()
}

// SetActiveTunnels sets the current tunnel count.
func (m *Metrics) SetActiveTunnels(n int) {
	m.tunnelsActive.Set(float64(n))
}

// IncWSConnections counts an accepted WebSocket connection.
func (m *Metrics) IncWSConnections() {
	m.wsConnections.Inc()
}

// RequestCount is a string convenience for JSON status responses.
func (m *Metrics) RequestCount() string {
	return strconv.FormatUint(m.totalRequests.Load(), 10)
}
