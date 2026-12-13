package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelserver/internal/acl"
	"github.com/rialsoft/tunnelserver/internal/auth"
	"github.com/rialsoft/tunnelserver/internal/config"
	"github.com/rialsoft/tunnelserver/internal/metrics"
	"github.com/rialsoft/tunnelserver/internal/protocol"
	"github.com/rialsoft/tunnelserver/internal/ratelimit"
	"github.com/rialsoft/tunnelserver/internal/server"
	"github.com/rialsoft/tunnelserver/internal/tunnel"
)

const testHash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func TestHandleWSSetsControlReadLimit(t *testing.T) {
	const token = "client-token"
	hash := auth.HashToken(token, []byte("0123456789abcdef"))
	store, err := auth.NewStore([]string{hash})
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	a := &api{
		cfg: cfg, clientStore: store, m: metrics.New(),
		reg:    tunnel.NewRegistry(true),
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ctx:    context.Background(),
	}
	srv := httptest.NewServer(http.HandlerFunc(a.handleWS))
	defer srv.Close()

	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	header.Set("Sec-WebSocket-Protocol", protocol.Subprotocol)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+protocol.ControlPath, header)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	// Write an oversized frame incrementally. Gorilla rejects it at the
	// socket reader with close code 1009; without a read limit the handler
	// would buffer it and reply with its own "bad_request" error frame.
	size := protocol.MaxControlFrameBytes + protocol.IDBytes + (1 << 20)
	writeErr := make(chan error, 1)
	go func() {
		w, err := ws.NextWriter(websocket.TextMessage)
		if err != nil {
			writeErr <- err
			return
		}
		chunk := bytes.Repeat([]byte("x"), 32<<10)
		for sent := 0; sent < size; {
			n := len(chunk)
			if size-sent < n {
				n = size - sent
			}
			if _, err := w.Write(chunk[:n]); err != nil {
				_ = w.Close()
				writeErr <- err
				return
			}
			sent += n
		}
		writeErr <- w.Close()
	}()
	select {
	case <-writeErr:
	case <-time.After(5 * time.Second):
		t.Fatal("oversized frame write hung")
	}

	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		_, _, err := ws.ReadMessage()
		if err == nil {
			continue
		}
		var closeErr *websocket.CloseError
		if errors.As(err, &closeErr) && closeErr.Code == websocket.CloseMessageTooBig {
			return
		}
		t.Fatalf("expected websocket close 1009 for oversized frame, got %v", err)
	}
}

func TestBuildAndConfigSmoke(t *testing.T) {
	t.Setenv("RAYLTUNNEL_TOKEN_HASHES", testHash)
	t.Setenv("RAYLTUNNEL_ADMIN_TOKEN_HASH", testHash)

	c, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}

	store, err := auth.NewStore([]string{testHash})
	if err != nil {
		t.Fatal(err)
	}
	_ = server.NewHandler(tunnel.NewRegistry(true), metrics.New(), store, store, time.Now(), true)

	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(cwd, "..", "..")
	bin := filepath.Join(t.TempDir(), "tunnelserver")
	cmd := exec.Command("go", "build", "-ldflags", "-X main.version=smoke", "-o", bin, "./cmd/tunnelserver")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}
	if info, err := os.Stat(bin); err != nil || info.Size() == 0 {
		t.Fatalf("binary missing or empty: %v", err)
	}
}

func testMuxAPI(t *testing.T) (*api, *auth.Store) {
	t.Helper()
	store, err := auth.NewStore([]string{testHash})
	if err != nil {
		t.Fatal(err)
	}
	return &api{
		cfg: config.Default(), clientStore: store, adminStore: store,
		m: metrics.New(), reg: tunnel.NewRegistry(true),
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ctx:    context.Background(),
	}, store
}

func TestMetricsNotOnPublicListener(t *testing.T) {
	env, store := testMuxAPI(t)
	aclMatcher, err := acl.NewMatcher(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	limiter := ratelimit.NewRegistry(env.cfg.RateLimit)
	defer limiter.Stop()
	publicAPI := server.NewHandler(env.reg, env.m, store, store, time.Now(), true)

	rec := httptest.NewRecorder()
	newPublicMux(env, publicAPI, aclMatcher, limiter).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /metrics on public listener: got %d, want 404 or 405", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "rayltunnel_") {
		t.Fatalf("public /metrics leaked metrics exposition: %s", rec.Body.String())
	}
}

func TestMetricsOnAdminListener(t *testing.T) {
	env, store := testMuxAPI(t)
	adminAPI := server.NewHandler(env.reg, env.m, store, store, time.Now(), false)

	rec := httptest.NewRecorder()
	newAdminMux(adminAPI, env.m).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics on admin listener: got %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "rayltunnel_tunnels_active") {
		t.Fatal("admin /metrics did not expose RaylTunnel metrics")
	}
}
