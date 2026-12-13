package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelserver/internal/acl"
	"github.com/rialsoft/tunnelserver/internal/config"
	"github.com/rialsoft/tunnelserver/internal/protocol"
	"github.com/rialsoft/tunnelserver/internal/ratelimit"
	"github.com/rialsoft/tunnelserver/internal/tunnel"
)

type stubMetrics struct{}

func (stubMetrics) IncRequest(string)             {}
func (stubMetrics) ObserveDuration(time.Duration) {}
func (stubMetrics) AddBytes(string, int64)        {}
func (stubMetrics) IncBlocked(string)             {}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newHandler(reg *tunnel.Registry, a *acl.Matcher, rl *ratelimit.Registry, cfg config.Config) http.Handler {
	return NewHandler(reg, a, rl, stubMetrics{}, testLogger(), cfg)
}

func newSession(t *testing.T, routes []protocol.RouteSpec, script func(*websocket.Conn)) (*tunnel.Session, func()) {
	t.Helper()
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		script(ws)
	}))
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	s := tunnel.NewSession("s1", "l1", routes, ws)
	s.SetOnline(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return s, func() {
		cancel()
		s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Run tidak berhenti")
		}
		srv.Close()
	}
}

func respondOK(ws *websocket.Conn, id uint64, body string) {
	protocol.WriteControl(ws, protocol.Message{
		V: protocol.Version, Type: protocol.TypeResponseStart, ID: id,
		Status: 200, Headers: http.Header{"Content-Type": []string{"text/plain"}},
	})
	ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(id, []byte(body)))
	ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(id, nil))
}

func reqTo(path string) *http.Request {
	r := httptest.NewRequest("GET", path, nil)
	r.RemoteAddr = "198.51.100.20:1234"
	return r
}

type timedRecorder struct {
	header http.Header
	code   int
	first  chan struct{}
	once   sync.Once
}

func newTimedRecorder() *timedRecorder {
	return &timedRecorder{header: make(http.Header), first: make(chan struct{})}
}
func (r *timedRecorder) Header() http.Header  { return r.header }
func (r *timedRecorder) WriteHeader(code int) { r.code = code }
func (r *timedRecorder) Flush()               {}
func (r *timedRecorder) Write(b []byte) (int, error) {
	r.once.Do(func() { close(r.first) })
	return len(b), nil
}

func TestProxyStreamsSSEWithoutBuffering(t *testing.T) {
	third := make(chan struct{})
	s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/sse", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			t.Errorf("read: %v", err)
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart, ID: m.ID,
			Status: 200, Headers: http.Header{"Content-Type": []string{"text/event-stream"}},
		})
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, []byte("data: 1\n\n")))
		time.Sleep(150 * time.Millisecond)
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, []byte("data: 2\n\n")))
		time.Sleep(150 * time.Millisecond)
		close(third)
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, []byte("data: 3\n\n")))
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, nil))
	})
	defer cleanup()

	reg := tunnel.NewRegistry(true)
	reg.Add(s)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	h := newHandler(reg, a, rl, config.Default())

	rec := newTimedRecorder()
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(rec, reqTo("/sse/events"))
		close(done)
	}()
	select {
	case <-rec.first:
	case <-time.After(3 * time.Second):
		t.Fatal("handler tidak menulis potongan pertama")
	}
	select {
	case <-third:
		t.Fatal("potongan pertama ditulis setelah potongan ketiga dikirim")
	default:
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handler tidak selesai")
	}
	if rec.code != 200 {
		t.Fatalf("status = %d", rec.code)
	}
}

func TestErrorMapping(t *testing.T) {
	cfg := config.Default()
	cfg.RateLimit = config.RateLimitConfig{
		GlobalPerIPRate: 100, GlobalPerIPBurst: 1,
		PerTunnelRate: 100, PerTunnelBurst: 100,
	}

	t.Run("no route", func(t *testing.T) {
		reg := tunnel.NewRegistry(true)
		a, _ := acl.NewMatcher(nil, nil)
		rl := ratelimit.NewRegistry(cfg.RateLimit)
		defer rl.Stop()
		rec := httptest.NewRecorder()
		newHandler(reg, a, rl, cfg).ServeHTTP(rec, reqTo("/missing"))
		if rec.Code != 404 {
			t.Fatalf("got %d", rec.Code)
		}
	})

	t.Run("acl deny", func(t *testing.T) {
		reg := tunnel.NewRegistry(true)
		a, _ := acl.NewMatcher(nil, []string{"198.51.100.0/24"})
		rl := ratelimit.NewRegistry(cfg.RateLimit)
		defer rl.Stop()
		rec := httptest.NewRecorder()
		newHandler(reg, a, rl, cfg).ServeHTTP(rec, reqTo("/x"))
		if rec.Code != 403 {
			t.Fatalf("got %d", rec.Code)
		}
	})

	t.Run("rate limited", func(t *testing.T) {
		s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
			for {
				m, err := protocol.ReadControl(ws)
				if err != nil {
					return
				}
				respondOK(ws, m.ID, "ok")
			}
		})
		defer cleanup()
		reg := tunnel.NewRegistry(true)
		reg.Add(s)
		a, _ := acl.NewMatcher(nil, nil)
		rl := ratelimit.NewRegistry(cfg.RateLimit)
		defer rl.Stop()
		h := newHandler(reg, a, rl, cfg)
		first := httptest.NewRecorder()
		h.ServeHTTP(first, reqTo("/x"))
		if first.Code != 200 {
			t.Fatalf("first got %d", first.Code)
		}
		second := httptest.NewRecorder()
		h.ServeHTTP(second, reqTo("/x"))
		if second.Code != 429 || second.Header().Get("Retry-After") == "" {
			t.Fatalf("second got %d %v", second.Code, second.Header())
		}
	})

	t.Run("session offline", func(t *testing.T) {
		s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
			// Terima request lalu putuskan: sesi menjadi offline di tengah request.
			ws.ReadMessage()
			ws.Close()
		})
		defer cleanup()
		reg := tunnel.NewRegistry(true)
		reg.Add(s)
		a, _ := acl.NewMatcher(nil, nil)
		rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
		defer rl.Stop()
		rec := httptest.NewRecorder()
		newHandler(reg, a, rl, cfg).ServeHTTP(rec, reqTo("/x"))
		if rec.Code != 502 {
			t.Fatalf("got %d", rec.Code)
		}
	})

	t.Run("stream error", func(t *testing.T) {
		s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
			m, err := protocol.ReadControl(ws)
			if err != nil {
				return
			}
			protocol.WriteControl(ws, protocol.Message{
				V: protocol.Version, Type: protocol.TypeStreamError,
				ID: m.ID, Message: "upstream unavailable",
			})
		})
		defer cleanup()
		reg := tunnel.NewRegistry(true)
		reg.Add(s)
		a, _ := acl.NewMatcher(nil, nil)
		rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
		defer rl.Stop()
		rec := httptest.NewRecorder()
		newHandler(reg, a, rl, cfg).ServeHTTP(rec, reqTo("/x"))
		if rec.Code != 502 {
			t.Fatalf("got %d", rec.Code)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
			for {
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
			}
		})
		defer cleanup()
		s.IdleTimeout = 100 * time.Millisecond
		reg := tunnel.NewRegistry(true)
		reg.Add(s)
		a, _ := acl.NewMatcher(nil, nil)
		rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
		defer rl.Stop()
		rec := httptest.NewRecorder()
		newHandler(reg, a, rl, cfg).ServeHTTP(rec, reqTo("/x"))
		if rec.Code != 504 {
			t.Fatalf("got %d", rec.Code)
		}
	})
}

func TestMapRoundTripErrorUsesSentinels(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"stream timeout", fmt.Errorf("wrapped: %w", tunnel.ErrStreamTimeout), http.StatusGatewayTimeout},
		{"deadline exceeded", context.DeadlineExceeded, http.StatusGatewayTimeout},
		{"max streams", fmt.Errorf("wrapped: %w", tunnel.ErrMaxStreams), http.StatusServiceUnavailable},
		{"stream failure", tunnel.ErrStreamFailed, http.StatusBadGateway},
		{"session closed", tunnel.ErrSessionClosed, http.StatusBadGateway},
		{"peer message mentions timeout", &tunnel.StreamError{Message: "idle timeout"}, http.StatusBadGateway},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mapRoundTripError(tt.err); got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}

type fakeNetError struct {
	msg     string
	timeout bool
}

func (e fakeNetError) Error() string   { return e.msg }
func (e fakeNetError) Timeout() bool   { return e.timeout }
func (e fakeNetError) Temporary() bool { return e.timeout }

var _ net.Error = fakeNetError{}

func TestMapRoundTripErrorClassifiesTransportTimeouts(t *testing.T) {
	t.Run("read deadline", func(t *testing.T) {
		err := fmt.Errorf("read control: %w", fakeNetError{msg: "i/o timeout", timeout: true})
		if got := mapRoundTripError(err); got != http.StatusGatewayTimeout {
			t.Fatalf("got %d, want 504", got)
		}
	})
	t.Run("non-timeout network error", func(t *testing.T) {
		err := fmt.Errorf("read control: %w", fakeNetError{msg: "connection refused"})
		if got := mapRoundTripError(err); got != http.StatusBadGateway {
			t.Fatalf("got %d, want 502", got)
		}
	})
}

// TestStreamErrorMessageDoesNotMapToTimeout verifies that a client-reported
// stream error maps to 502 even when its free-form message contains words that
// describe a genuine timeout.
func TestStreamErrorMessageDoesNotMapToTimeout(t *testing.T) {
	s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeStreamError,
			ID: m.ID, Message: "idle timeout while reading upstream",
		})
	})
	defer cleanup()
	reg := tunnel.NewRegistry(true)
	reg.Add(s)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	rec := httptest.NewRecorder()
	newHandler(reg, a, rl, config.Default()).ServeHTTP(rec, reqTo("/x"))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("got %d, want 502", rec.Code)
	}
}

// TestOfflineSessionReturnsBadGateway memakai sesi yang memang sudah offline
// (bukan koneksi yang diputus di tengah request): Match harus tetap menemukan
// rutenya sehingga proxy membalas 502, bukan 404.
func TestOfflineSessionReturnsBadGateway(t *testing.T) {
	reg := tunnel.NewRegistry(true)
	s := tunnel.NewSession("s1", "l1", []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, nil)
	s.SetOnline(false)
	if err := reg.Add(s); err != nil {
		t.Fatal(err)
	}
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	rec := httptest.NewRecorder()
	newHandler(reg, a, rl, config.Default()).ServeHTTP(rec, reqTo("/x"))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("got %d, want 502", rec.Code)
	}
}

func TestProxyAbortsOnMidStreamErrorAndCountsIt(t *testing.T) {
	s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/sse", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart,
			ID: m.ID, Status: 200, Headers: http.Header{"Content-Type": []string{"text/event-stream"}},
		})
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, []byte("data: partial\n\n")))
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeStreamError,
			ID: m.ID, Message: "upstream died",
		})
		// Keep the socket alive: a lost stream_error would hang the body
		// read until the idle timeout instead of aborting promptly.
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	})
	defer cleanup()
	s.IdleTimeout = 3 * time.Second
	reg := tunnel.NewRegistry(true)
	reg.Add(s)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	m := &countingMetrics{}
	rec := newTimedRecorder()
	done := make(chan struct{})
	go func() {
		NewHandler(reg, a, rl, m, testLogger(), config.Default()).ServeHTTP(rec, reqTo("/sse/events"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("proxy tidak berhenti setelah stream_error di tengah response")
	}
	if got := m.streamErrors.Load(); got != 1 {
		t.Fatalf("rayltunnel_stream_errors_total = %d, want 1", got)
	}
}

type countingMetrics struct {
	stubMetrics
	streamErrors atomic.Int64
	mu           sync.Mutex
	statuses     []string
	durations    []time.Duration
}

func (m *countingMetrics) IncStreamErrors() { m.streamErrors.Add(1) }

func (m *countingMetrics) IncRequest(status string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statuses = append(m.statuses, status)
}

func (m *countingMetrics) ObserveDuration(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.durations = append(m.durations, d)
}

func (m *countingMetrics) recorded(status string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.statuses {
		if s == status {
			return true
		}
	}
	return false
}

func (m *countingMetrics) durationCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.durations)
}

type labeledCountingMetrics struct {
	countingMetrics
	mu              sync.Mutex
	requestLabels   [][3]string
	durationSamples int
}

func (m *labeledCountingMetrics) IncRequestWithLabels(tunnelID, route, status string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requestLabels = append(m.requestLabels, [3]string{tunnelID, route, status})
}

func (m *labeledCountingMetrics) ObserveDurationWithLabels(tunnelID, route string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.durationSamples++
}

func TestBlockedStatusesCounted(t *testing.T) {
	limitCfg := config.RateLimitConfig{
		GlobalPerIPRate: 100, GlobalPerIPBurst: 100,
		PerTunnelRate: 100, PerTunnelBurst: 100,
	}

	t.Run("no route", func(t *testing.T) {
		reg := tunnel.NewRegistry(true)
		a, _ := acl.NewMatcher(nil, nil)
		rl := ratelimit.NewRegistry(limitCfg)
		defer rl.Stop()
		m := &countingMetrics{}
		rec := httptest.NewRecorder()
		NewHandler(reg, a, rl, m, testLogger(), config.Default()).ServeHTTP(rec, reqTo("/missing"))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("got %d, want 404", rec.Code)
		}
		if !m.recorded("404") {
			t.Fatalf("metrik status 404 tidak tercatat: %v", m.statuses)
		}
		if got := m.durationCount(); got != 1 {
			t.Fatalf("durasi tercatat %d kali, want 1", got)
		}
	})

	t.Run("acl deny", func(t *testing.T) {
		reg := tunnel.NewRegistry(true)
		a, _ := acl.NewMatcher(nil, []string{"198.51.100.0/24"})
		rl := ratelimit.NewRegistry(limitCfg)
		defer rl.Stop()
		m := &countingMetrics{}
		rec := httptest.NewRecorder()
		NewHandler(reg, a, rl, m, testLogger(), config.Default()).ServeHTTP(rec, reqTo("/x"))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("got %d, want 403", rec.Code)
		}
		if !m.recorded("403") {
			t.Fatalf("metrik status 403 tidak tercatat: %v", m.statuses)
		}
		if got := m.durationCount(); got != 1 {
			t.Fatalf("durasi tercatat %d kali, want 1", got)
		}
	})

	t.Run("rate limited", func(t *testing.T) {
		s := tunnel.NewSession("s1", "l1", []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, nil)
		s.SetOnline(false)
		reg := tunnel.NewRegistry(true)
		if err := reg.Add(s); err != nil {
			t.Fatal(err)
		}
		a, _ := acl.NewMatcher(nil, nil)
		rlCfg := limitCfg
		rlCfg.GlobalPerIPBurst = 1
		rl := ratelimit.NewRegistry(rlCfg)
		defer rl.Stop()
		m := &countingMetrics{}
		h := NewHandler(reg, a, rl, m, testLogger(), config.Default())
		first := httptest.NewRecorder()
		h.ServeHTTP(first, reqTo("/x"))
		if first.Code != http.StatusBadGateway {
			t.Fatalf("first got %d, want 502", first.Code)
		}
		second := httptest.NewRecorder()
		h.ServeHTTP(second, reqTo("/x"))
		if second.Code != http.StatusTooManyRequests {
			t.Fatalf("second got %d, want 429", second.Code)
		}
		if !m.recorded("429") {
			t.Fatalf("metrik status 429 tidak tercatat: %v", m.statuses)
		}
		if got := m.durationCount(); got != 2 {
			t.Fatalf("durasi tercatat %d kali, want 2", got)
		}
	})

	t.Run("labels empty when tunnel unknown", func(t *testing.T) {
		reg := tunnel.NewRegistry(true)
		a, _ := acl.NewMatcher(nil, nil)
		rl := ratelimit.NewRegistry(limitCfg)
		defer rl.Stop()
		m := &labeledCountingMetrics{}
		rec := httptest.NewRecorder()
		NewHandler(reg, a, rl, m, testLogger(), config.Default()).ServeHTTP(rec, reqTo("/missing"))
		if len(m.requestLabels) != 1 || m.requestLabels[0] != [3]string{"", "", "404"} {
			t.Fatalf("labels = %v, want [[  404]]", m.requestLabels)
		}
		if m.durationSamples != 1 {
			t.Fatalf("durasi berlabel tercatat %d kali, want 1", m.durationSamples)
		}
	})
}

func TestRequestBodyOverLimitReturns413(t *testing.T) {
	s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
		for {
			_, b, err := ws.ReadMessage()
			if err != nil {
				return
			}
			id, payload, err := protocol.DecodeChunk(b)
			if err != nil || len(payload) != 0 {
				continue
			}
			respondOK(ws, id, "ok")
			return
		}
	})
	defer cleanup()
	reg := tunnel.NewRegistry(true)
	reg.Add(s)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	cfg := config.Default()
	cfg.Limits.MaxRequestBodyBytes = 16
	r := reqTo("/x")
	r.Method = http.MethodPost
	r.Body = io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("a"), 64)))
	r.ContentLength = 64
	rec := httptest.NewRecorder()
	newHandler(reg, a, rl, cfg).ServeHTTP(rec, r)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("body melebihi batas harus 413, got %d", rec.Code)
	}
}

func TestResponseBodyOverLimitRecordsFailure(t *testing.T) {
	for _, tc := range []struct {
		name       string
		body       string
		wantStatus string
	}{
		{"over limit", strings.Repeat("x", 64), "502"},
		{"exact limit", strings.Repeat("x", 16), "200"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
				m, err := protocol.ReadControl(ws)
				if err != nil {
					return
				}
				respondOK(ws, m.ID, tc.body)
			})
			defer cleanup()
			reg := tunnel.NewRegistry(true)
			reg.Add(s)
			a, _ := acl.NewMatcher(nil, nil)
			rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
			defer rl.Stop()
			cfg := config.Default()
			cfg.Limits.MaxResponseBodyBytes = 16
			m := &countingMetrics{}
			rec := httptest.NewRecorder()
			NewHandler(reg, a, rl, m, testLogger(), cfg).ServeHTTP(rec, reqTo("/x"))
			if len(rec.Body.String()) > 16 {
				t.Fatalf("body melebihi batas ditulis: %d bytes", rec.Body.Len())
			}
			if !m.recorded(tc.wantStatus) {
				t.Fatalf("metrik status %q tidak tercatat: %v", tc.wantStatus, m.statuses)
			}
		})
	}
}

func TestInvalidResponseStatusReturnsBadGateway(t *testing.T) {
	s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart,
			ID: m.ID, Status: 0, Headers: http.Header{},
		})
	})
	defer cleanup()
	reg := tunnel.NewRegistry(true)
	reg.Add(s)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	rec := httptest.NewRecorder()
	newHandler(reg, a, rl, config.Default()).ServeHTTP(rec, reqTo("/x"))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status 0 harus menghasilkan 502, got %d", rec.Code)
	}
}

func TestHopByHopHeadersStripped(t *testing.T) {
	seen := make(chan protocol.Message, 1)
	s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		seen <- m
		respondOK(ws, m.ID, "ok")
	})
	defer cleanup()
	reg := tunnel.NewRegistry(true)
	reg.Add(s)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()

	r := reqTo("/x/y")
	r.Host = "public.example"
	for k, v := range map[string]string{
		"Connection":      "keep-alive",
		"Keep-Alive":      "timeout=5",
		"X-Forwarded-For": "1.2.3.4",
		"Authorization":   "Bearer public-token",
		"X-Custom":        "kept",
	} {
		r.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	newHandler(reg, a, rl, config.Default()).ServeHTTP(rec, r)
	if rec.Code != 200 {
		t.Fatalf("got %d", rec.Code)
	}
	var m protocol.Message
	select {
	case m = <-seen:
	case <-time.After(2 * time.Second):
		t.Fatal("request tidak diterima client")
	}
	for _, k := range []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "TE", "Trailer", "Transfer-Encoding", "Upgrade", "Host"} {
		if _, ok := m.Headers[http.CanonicalHeaderKey(k)]; ok {
			t.Errorf("header %s tidak boleh diteruskan", k)
		}
	}
	if got := m.Headers.Get("X-Forwarded-For"); got != "198.51.100.20" {
		t.Errorf("X-Forwarded-For = %q", got)
	}
	if got := m.Headers.Get("X-Rayltunnel-Session"); got != "s1" {
		t.Errorf("X-Rayltunnel-Session = %q", got)
	}
	if got := m.Headers.Get("X-Forwarded-Host"); got != "public.example" {
		t.Errorf("X-Forwarded-Host = %q", got)
	}
	if got := m.Headers.Get("X-Forwarded-Proto"); got != "http" {
		t.Errorf("X-Forwarded-Proto = %q", got)
	}
	if got := m.Headers.Get("Authorization"); got != "Bearer public-token" {
		t.Errorf("Authorization = %q", got)
	}
	if got := m.Headers.Get("X-Custom"); got != "kept" {
		t.Errorf("X-Custom = %q", got)
	}
}

func TestForwardedProtoOnlyFromTrustedPeer(t *testing.T) {
	for _, tc := range []struct {
		name     string
		trusted  []string
		baseURL  string
		incoming string
		want     string
	}{
		{"untrusted peer cannot spoof https", nil, "http://localhost:8080", "https", "http"},
		{"trusted proxy proto honored", []string{"198.51.100.0/24"}, "http://localhost:8080", "https", "https"},
		{"derived from https base url", nil, "https://tunnel.example.com", "http", "https"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seen := make(chan string, 1)
			s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
				m, err := protocol.ReadControl(ws)
				if err != nil {
					return
				}
				seen <- m.Headers.Get("X-Forwarded-Proto")
				respondOK(ws, m.ID, "ok")
			})
			defer cleanup()
			reg := tunnel.NewRegistry(true)
			reg.Add(s)
			a, _ := acl.NewMatcher(nil, nil)
			rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
			defer rl.Stop()
			cfg := config.Default()
			cfg.TrustedProxies = tc.trusted
			cfg.BaseURL = tc.baseURL
			r := reqTo("/x")
			r.Header.Set("X-Forwarded-Proto", tc.incoming)
			rec := httptest.NewRecorder()
			newHandler(reg, a, rl, cfg).ServeHTTP(rec, r)
			if rec.Code != 200 {
				t.Fatalf("got %d", rec.Code)
			}
			select {
			case got := <-seen:
				if got != tc.want {
					t.Fatalf("X-Forwarded-Proto = %q, want %q", got, tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("request tidak diterima client")
			}
		})
	}
}

func TestIngressRouteMatching(t *testing.T) {
	seen := make(chan string, 2)
	script := func(name string) func(*websocket.Conn) {
		return func(ws *websocket.Conn) {
			for {
				m, err := protocol.ReadControl(ws)
				if err != nil {
					return
				}
				seen <- name + ":" + m.Path
				respondOK(ws, m.ID, "ok")
			}
		}
	}
	s1, c1 := newSession(t, []protocol.RouteSpec{{Prefix: "/api", Target: "http://127.0.0.1:1", StripPrefix: true}}, script("s1"))
	defer c1()
	s2, c2 := newSession(t, []protocol.RouteSpec{{Prefix: "/api/v1", Target: "http://127.0.0.1:2", StripPrefix: true}}, script("s2"))
	defer c2()
	s1.ID = "s1"
	s2.ID = "s2"
	reg := tunnel.NewRegistry(true)
	reg.Add(s1)
	reg.Add(s2)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	h := newHandler(reg, a, rl, config.Default())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, reqTo("/api/v1/chat"))
	if rec.Code != 200 {
		t.Fatalf("got %d", rec.Code)
	}
	select {
	case got := <-seen:
		// Server mengirim path publik apa adanya; client yang melakukan strip
		// sesuai RouteSpec agar bisa memilih rute berdasarkan prefix asli.
		if got != "s2:/api/v1/chat" {
			t.Fatalf("routing = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request tidak diterima")
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqTo("/apiary"))
	if rec.Code != 404 {
		t.Fatalf("/apiary got %d", rec.Code)
	}
}

func TestResponseHeadersSanitized(t *testing.T) {
	s, cleanup := newSession(t, []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart, ID: m.ID, Status: 201,
			Headers: http.Header{
				"Content-Type":   []string{"text/plain"},
				"Content-Length": []string{"99"},
				"Connection":     []string{"keep-alive"},
			},
		})
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, []byte("ok")))
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, nil))
	})
	defer cleanup()
	reg := tunnel.NewRegistry(true)
	reg.Add(s)
	a, _ := acl.NewMatcher(nil, nil)
	rl := ratelimit.NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 100, GlobalPerIPBurst: 100, PerTunnelRate: 100, PerTunnelBurst: 100})
	defer rl.Stop()
	rec := httptest.NewRecorder()
	newHandler(reg, a, rl, config.Default()).ServeHTTP(rec, reqTo("/x"))
	if rec.Code != 201 || rec.Body.String() != "ok" {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Content-Length") != "" {
		t.Fatal("Content-Length tidak boleh diteruskan")
	}
	if _, ok := rec.Header()["Connection"]; ok {
		t.Fatal("Connection tidak boleh diteruskan")
	}
}

func TestFinishUsesStableTokenLabel(t *testing.T) {
	m := &labeledCountingMetrics{}
	h := &handler{m: m, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	route := protocol.RouteSpec{Prefix: "/api"}
	started := time.Now()
	// A reconnecting client gets a fresh session ID every time. All those
	// requests must collapse onto one bounded Prometheus label set.
	for i := 0; i < 20; i++ {
		s := tunnel.NewSession(fmt.Sprintf("session-%d", i), "abc12345", []protocol.RouteSpec{route}, nil)
		finish(h, s, route, http.StatusOK, started, 0, 0)
	}
	m.mu.Lock()
	labels := append([][3]string(nil), m.requestLabels...)
	m.mu.Unlock()
	if len(labels) != 20 {
		t.Fatalf("got %d request samples, want 20", len(labels))
	}
	for _, got := range labels {
		if got[0] != "abc12345" {
			t.Fatalf("metric tunnel label = %q, want stable token label %q", got[0], "abc12345")
		}
		if got[1] != "/api" || got[2] != "200" {
			t.Fatalf("unexpected metric labels: %q", got)
		}
	}
}
