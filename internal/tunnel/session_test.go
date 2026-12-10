package tunnel

import (
	"context"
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
