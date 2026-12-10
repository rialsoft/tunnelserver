package protocol

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
)

func TestControlRoundTrip(t *testing.T) {
	m := Message{V: Version, Type: TypeRequest, ID: 42, Method: "POST",
		Path: "/ollama/v1/chat", RawQuery: "stream=true", HasBody: true,
		Headers: http.Header{"Content-Type": []string{"application/json"}}}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeControl(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != TypeRequest || got.ID != 42 || got.Path != "/ollama/v1/chat" ||
		got.RawQuery != "stream=true" || !got.HasBody {
		t.Fatalf("got %+v", got)
	}
	if got.Headers.Get("Content-Type") != "application/json" {
		t.Fatalf("header hilang: %+v", got.Headers)
	}
}

func TestStripPath(t *testing.T) {
	cases := map[string]string{
		"/ollama/api/tags": "/api/tags",
		"/ollama":          "/",
		"/ollamaX/tags":    "/ollamaX/tags",
		"/other/tags":      "/other/tags",
	}
	for in, want := range cases {
		if got := StripPath(in, "/ollama"); got != want {
			t.Fatalf("StripPath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEncodeDecodeChunk(t *testing.T) {
	frame := EncodeChunk(0x0102030405060708, []byte("hello"))
	if len(frame) != IDBytes+5 {
		t.Fatalf("panjang = %d", len(frame))
	}
	id, payload, err := DecodeChunk(frame)
	if err != nil || id != 0x0102030405060708 || string(payload) != "hello" {
		t.Fatalf("got %d %q %v", id, payload, err)
	}
}

func TestInterleavedChunkDecode(t *testing.T) {
	for _, want := range []uint64{1, 2, 1, 2} {
		id, payload, err := DecodeChunk(EncodeChunk(want, []byte{byte(want)}))
		if err != nil || id != want || len(payload) != 1 || payload[0] != byte(want) {
			t.Fatalf("got %d %v %v, want %d", id, payload, err, want)
		}
	}
}

func TestDecodeChunkRejectsShortAndOversized(t *testing.T) {
	if _, _, err := DecodeChunk([]byte{1, 2, 3}); err == nil {
		t.Fatal("harus error untuk frame pendek")
	}
	big := make([]byte, IDBytes+MaxChunkBytes+1)
	if _, _, err := DecodeChunk(big); err == nil {
		t.Fatal("harus error untuk payload besar")
	}
	// EncodeChunk memotong payload berlebih ke batas.
	frame := EncodeChunk(1, make([]byte, MaxChunkBytes+100))
	if len(frame) != IDBytes+MaxChunkBytes {
		t.Fatalf("panjang = %d", len(frame))
	}
}

func TestReadControlEnforcesVersionAndSize(t *testing.T) {
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		c.WriteMessage(websocket.TextMessage, []byte(`{"v":2,"type":"register"}`))
		c.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("x", MaxControlFrameBytes+1)))
	}))
	defer srv.Close()

	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	if _, err := ReadControl(ws); err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("versi salah harus error, got %v", err)
	}
	if _, err := ReadControl(ws); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("frame besar harus error, got %v", err)
	}
}

func TestWriteControl(t *testing.T) {
	gotCh := make(chan Message, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		m, err := ReadControl(c)
		if err != nil {
			t.Errorf("ReadControl: %v", err)
			return
		}
		gotCh <- m
	}))
	defer srv.Close()

	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteControl(ws, Message{V: Version, Type: TypeRegister, Routes: []RouteSpec{{Prefix: "/ollama", Target: "http://127.0.0.1:11434"}}}); err != nil {
		t.Fatal(err)
	}
	got := <-gotCh
	ws.Close()
	if got.Type != TypeRegister || len(got.Routes) != 1 || got.Routes[0].Prefix != "/ollama" {
		t.Fatalf("got %+v", got)
	}
}
