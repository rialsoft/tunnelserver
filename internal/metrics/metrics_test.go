package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposition(t *testing.T) {
	m := New()
	m.IncRequest("200")
	m.IncBlocked("acl")
	m.SetActiveTunnels(2)
	m.IncWSConnections()
	m.AddBytes("response", 42)
	m.ObserveDuration(15 * time.Millisecond)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d", rec.Code)
	}
	for _, s := range []string{
		"aitunnel_requests_total", "aitunnel_blocked_total", "aitunnel_tunnels_active",
		"aitunnel_ws_connections_total", "aitunnel_response_bytes_total",
		"aitunnel_request_duration_seconds",
	} {
		if !strings.Contains(rec.Body.String(), s) {
			t.Errorf("metrik %s tidak ada", s)
		}
	}
}

func TestMetricsCounts(t *testing.T) {
	m := New()
	m.IncRequestWithLabels("s1", "/api", "200")
	m.IncRequestWithLabels("s1", "/api", "404")
	if got := m.TotalRequests(); got != 2 {
		t.Fatalf("total requests = %d", got)
	}
}
