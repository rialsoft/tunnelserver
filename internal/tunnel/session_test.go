package tunnel

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelserver/internal/protocol"
)

type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return true }

func TestStopClassifiesTransportDeadlineAsStreamTimeout(t *testing.T) {
	s := NewSession("s1", "l1", nil, nil)
	cause := fmt.Errorf("read control: %w", timeoutNetError{})
	s.stop(cause)
	got := s.err()
	if !errors.Is(got, ErrStreamTimeout) {
		t.Fatalf("session error %v does not wrap ErrStreamTimeout", got)
	}
	if got.Error() != cause.Error() {
		t.Fatalf("message changed: got %q, want %q", got.Error(), cause.Error())
	}
}

// newWSSession starts a scripted WebSocket peer and a live Session driven by
// Run. The peer script runs in the HTTP server goroutine.
func newWSSession(t *testing.T, routes []protocol.RouteSpec, script func(*websocket.Conn)) (*Session, func()) {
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
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	s := NewSession("s1", "l1", routes, ws)
	s.SetOnline(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	cleanup := func() {
		cancel()
		s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Run tidak berhenti")
		}
		srv.Close()
	}
	return s, cleanup
}

func requestMsg(id uint64) protocol.Message {
	return protocol.Message{
		V: protocol.Version, Type: protocol.TypeRequest, ID: id,
		Method: "GET", Path: "/ollama/x", Headers: http.Header{},
	}
}

func TestRoundTripAndConcurrentStreamsInterleaved(t *testing.T) {
	s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
		ids := make([]uint64, 0, 2)
		for i := 0; i < 2; i++ {
			m, err := protocol.ReadControl(ws)
			if err != nil {
				t.Errorf("read request: %v", err)
				return
			}
			if m.Type != protocol.TypeRequest {
				t.Errorf("unexpected type %q", m.Type)
			}
			ids = append(ids, m.ID)
		}
		for _, id := range ids {
			if err := protocol.WriteControl(ws, protocol.Message{
				V: protocol.Version, Type: protocol.TypeResponseStart, ID: id,
				Status: 200, Headers: http.Header{"X-Test": []string{"yes"}},
			}); err != nil {
				t.Errorf("write start: %v", err)
			}
		}
		for _, id := range ids {
			ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(id, []byte(fmt.Sprintf("body-%d", id))))
		}
		// EOF frames interleaved in the opposite order.
		for i := len(ids) - 1; i >= 0; i-- {
			ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(ids[i], nil))
		}
	})
	defer cleanup()

	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := uint64(i + 1)
			st, h, body, err := s.RoundTrip(ctx, requestMsg(id), nil)
			if err != nil || st != 200 {
				t.Errorf("got %d %v", st, err)
				return
			}
			if h.Get("X-Test") != "yes" {
				t.Errorf("headers = %v", h)
			}
			b, err := io.ReadAll(body)
			body.Close()
			if err != nil || string(b) != fmt.Sprintf("body-%d", id) {
				t.Errorf("got %q %v", b, err)
			}
		}(i)
	}
	wg.Wait()
}

func TestSSEStreamIsFlushedPerChunk(t *testing.T) {
	third := make(chan struct{})
	s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			t.Errorf("read: %v", err)
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart,
			ID: m.ID, Status: 200, Headers: http.Header{"Content-Type": []string{"text/event-stream"}},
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

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, _, body, err := s.RoundTrip(ctx, requestMsg(7), nil)
	if err != nil || st != 200 {
		t.Fatalf("got %d %v", st, err)
	}
	defer body.Close()
	first := make(chan string, 1)
	go func() {
		buf := make([]byte, 64)
		n, err := body.Read(buf)
		if err != nil {
			first <- "ERR:" + err.Error()
			return
		}
		first <- string(buf[:n])
	}()
	select {
	case got := <-first:
		if got != "data: 1\n\n" {
			t.Fatalf("first chunk = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("chunk pertama tidak segera tersedia")
	}
	select {
	case <-third:
		t.Fatal("chunk pertama terbaca setelah chunk ketiga dikirim")
	default:
	}
	rest, err := io.ReadAll(body)
	if err != nil || string(rest) != "data: 2\n\ndata: 3\n\n" {
		t.Fatalf("rest = %q %v", rest, err)
	}
}

func TestRunEnforcesFrameReadLimit(t *testing.T) {
	oversized := bytes.Repeat([]byte("x"), protocol.MaxControlFrameBytes+protocol.IDBytes+1)
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		_ = ws.WriteMessage(websocket.TextMessage, oversized)
	}))
	defer srv.Close()

	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession("s1", "l1", nil, ws)
	done := make(chan error, 1)
	go func() { done <- s.Run(context.Background()) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "read limit exceeded") {
			t.Fatalf("oversized frame must be rejected by the socket read limit, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run tidak berhenti setelah frame besar")
	}
}

func TestHeartbeatClosesDeadConnection(t *testing.T) {
	up := websocket.Upgrader{}
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		<-release // sengaja tidak membaca, sehingga tidak ada pong
	}))
	defer srv.Close()
	defer close(release)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession("s1", "l1", nil, ws)
	s.PingInterval = 10 * time.Millisecond
	s.PongWait = 60 * time.Millisecond
	done := make(chan error, 1)
	go func() { done <- s.Run(context.Background()) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("koneksi mati harus menghasilkan error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("heartbeat tidak mendeteksi koneksi mati")
	}
}

func TestMaxStreams(t *testing.T) {
	s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	})
	defer cleanup()
	s.MaxStreams = 32
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s.RoundTrip(ctx, requestMsg(uint64(i+1)), nil)
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for s.ActiveStreams() < 32 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := s.ActiveStreams(); got != 32 {
		t.Fatalf("active streams = %d", got)
	}
	_, _, _, err := s.RoundTrip(ctx, requestMsg(1000), nil)
	if err == nil || !strings.Contains(err.Error(), "max streams") {
		t.Fatalf("stream ke-33 harus error, got %v", err)
	}
}

func TestFloodedStreamDoesNotFreezeOtherStreams(t *testing.T) {
	started := make(chan struct{})
	s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
		one, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		two, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		first, second := one, two
		if one.ID != 51 {
			first, second = two, one
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart, ID: first.ID, Status: 200,
		})
		<-started
		// 17 unread chunks exceed the data channel capacity (16). The
		// reader must not block here until the full idle timeout.
		for i := 0; i < 17; i++ {
			if err := ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(first.ID, []byte("x"))); err != nil {
				return
			}
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart, ID: second.ID, Status: 200,
		})
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(second.ID, []byte("payload-B")))
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(second.ID, nil))
	})
	defer cleanup()
	s.IdleTimeout = 5 * time.Second
	s.DeliveryTimeout = 100 * time.Millisecond

	type result struct {
		status int
		err    error
	}
	resA := make(chan result, 1)
	resB := make(chan result, 1)
	ctx := context.Background()
	go func() {
		st, _, _, err := s.RoundTrip(ctx, requestMsg(51), nil)
		resA <- result{st, err}
	}()
	go func() {
		st, _, _, err := s.RoundTrip(ctx, requestMsg(52), nil)
		resB <- result{st, err}
	}()
	select {
	case r := <-resA:
		if r.err != nil || r.status != 200 {
			t.Fatalf("first stream: %d %v", r.status, r.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first stream tidak menerima response_start")
	}
	close(started)
	select {
	case <-resB:
		// The session may be closed after the backpressure timeout; what
		// matters is that the reader is not frozen for the idle timeout.
	case <-time.After(2 * time.Second):
		t.Fatal("stream kedua menggantung karena reader diblokir stream pertama")
	}
}

func TestDuplicateResponseStartDoesNotFreezeSession(t *testing.T) {
	started := make(chan struct{})
	s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
		one, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		two, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		first, second := one, two
		if one.ID != 61 {
			first, second = two, one
		}
		start := protocol.Message{V: protocol.Version, Type: protocol.TypeResponseStart, ID: first.ID, Status: 200}
		protocol.WriteControl(ws, start)
		<-started
		protocol.WriteControl(ws, start) // duplicate: nobody reads st.start again
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart, ID: second.ID, Status: 200,
		})
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(second.ID, []byte("payload-B")))
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(second.ID, nil))
	})
	defer cleanup()
	s.IdleTimeout = 5 * time.Second
	s.DeliveryTimeout = 100 * time.Millisecond

	resA := make(chan error, 1)
	resB := make(chan error, 1)
	ctx := context.Background()
	go func() { _, _, _, err := s.RoundTrip(ctx, requestMsg(61), nil); resA <- err }()
	go func() { _, _, _, err := s.RoundTrip(ctx, requestMsg(62), nil); resB <- err }()
	select {
	case err := <-resA:
		if err != nil {
			t.Fatalf("first stream: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first stream tidak menerima response_start")
	}
	close(started)
	select {
	case <-resB:
	case <-time.After(2 * time.Second):
		t.Fatal("response_start duplikat memblokir reader sampai idle timeout")
	}
}

func TestStreamErrorAfterResponseStartSurfacesFromBody(t *testing.T) {
	s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeResponseStart,
			ID: m.ID, Status: 200, Headers: http.Header{},
		})
		ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, []byte("partial")))
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeStreamError,
			ID: m.ID, Message: "upstream failed mid-SSE",
		})
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	})
	defer cleanup()
	// The error must arrive promptly; without an error channel the body read
	// would hang until this idle timeout and the error would be lost.
	s.IdleTimeout = 3 * time.Second
	_, _, body, err := s.RoundTrip(context.Background(), requestMsg(41), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	readErr := make(chan error, 1)
	go func() {
		buf := make([]byte, 64)
		for {
			_, err := body.Read(buf)
			if err != nil {
				readErr <- err
				return
			}
		}
	}()
	select {
	case err := <-readErr:
		if err == nil || !strings.Contains(err.Error(), "upstream failed mid-SSE") {
			t.Fatalf("stream_error tidak diteruskan ke body reader: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("body reader menggantung setelah stream_error")
	}
}

func TestInvalidResponseStatusIsRejected(t *testing.T) {
	for _, status := range []int{0, 99, 1000} {
		t.Run(fmt.Sprintf("status_%d", status), func(t *testing.T) {
			s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
				m, err := protocol.ReadControl(ws)
				if err != nil {
					return
				}
				protocol.WriteControl(ws, protocol.Message{
					V: protocol.Version, Type: protocol.TypeResponseStart,
					ID: m.ID, Status: status, Headers: http.Header{},
				})
			})
			defer cleanup()
			_, _, body, err := s.RoundTrip(context.Background(), requestMsg(31), nil)
			if err == nil || !strings.Contains(err.Error(), "invalid response status") {
				if body != nil {
					body.Close()
				}
				t.Fatalf("status %d harus ditolak, got body=%v err=%v", status, body != nil, err)
			}
		})
	}
}

func TestStreamErrorAndClose(t *testing.T) {
	s, cleanup := newWSSession(t, nil, func(ws *websocket.Conn) {
		m, err := protocol.ReadControl(ws)
		if err != nil {
			return
		}
		protocol.WriteControl(ws, protocol.Message{
			V: protocol.Version, Type: protocol.TypeStreamError,
			ID: m.ID, Message: "upstream failed",
		})
	})
	defer cleanup()
	_, _, _, err := s.RoundTrip(context.Background(), requestMsg(11), nil)
	if err == nil || !strings.Contains(err.Error(), "upstream failed") {
		t.Fatalf("stream_error harus diteruskan, got %v", err)
	}
}
