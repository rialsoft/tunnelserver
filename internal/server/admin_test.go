package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rialsoft/tunnelserver/internal/auth"
	"github.com/rialsoft/tunnelserver/internal/metrics"
	"github.com/rialsoft/tunnelserver/internal/protocol"
	"github.com/rialsoft/tunnelserver/internal/tunnel"
)

var (
	adminHash  = auth.HashToken("admin-token", []byte("0123456789abcdef"))
	clientHash = auth.HashToken("client-token", []byte("fedcba9876543210"))
)

func setup(t *testing.T, allowClientTokens bool) (*tunnel.Registry, *auth.Store, *auth.Store, http.Handler) {
	t.Helper()
	adminStore, err := auth.NewStore([]string{adminHash})
	if err != nil {
		t.Fatal(err)
	}
	clientStore, err := auth.NewStore([]string{clientHash})
	if err != nil {
		t.Fatal(err)
	}
	reg := tunnel.NewRegistry(true)
	routes := []protocol.RouteSpec{{Prefix: "/api", Target: "http://127.0.0.1:11434"}}
	s1 := tunnel.NewSession("s1", auth.Label(clientHash), routes, nil)
	s2 := tunnel.NewSession("s2", "other-label", routes, nil)
	s1.SetOnline(true)
	s2.SetOnline(true)
	if err := reg.Add(s1); err != nil {
		t.Fatal(err)
	}
	if err := reg.Add(s2); err != nil {
		t.Fatal(err)
	}
	return reg, adminStore, clientStore, NewHandler(reg, metrics.New(), adminStore, clientStore, time.Now().Add(-time.Hour), allowClientTokens)
}

func do(h http.Handler, method, path, bearer string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	r := httptest.NewRequest(method, path, nil)
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	h.ServeHTTP(rec, r)
	return rec
}

func TestAdminRequiresBearer(t *testing.T) {
	_, _, _, h := setup(t, false)
	rec := do(h, http.MethodGet, "/api/tunnels", "")
	if rec.Code != 401 {
		t.Fatalf("got %d", rec.Code)
	}
	rec = do(h, http.MethodGet, "/api/tunnels", "wrong")
	if rec.Code != 401 {
		t.Fatalf("got %d", rec.Code)
	}
}

func TestAdminListenerRejectsClientTokens(t *testing.T) {
	_, _, _, h := setup(t, false)
	for _, path := range []string{"/api/tunnels/s1/status", "/api/tunnels", "/api/status"} {
		rec := do(h, http.MethodGet, path, "client-token")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("client token accepted on %s: got %d", path, rec.Code)
		}
	}
	rec := do(h, http.MethodDelete, "/api/tunnels/s1", "client-token")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("client token accepted for DELETE: got %d", rec.Code)
	}
}

func TestClientCanReadOwnStatus(t *testing.T) {
	_, _, _, h := setup(t, true)
	rec := do(h, http.MethodGet, "/api/tunnels/s1/status", "client-token")
	if rec.Code != 200 {
		t.Fatalf("own status got %d: %s", rec.Code, rec.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["id"] != "s1" {
		t.Fatalf("body = %v", body)
	}
	rec = do(h, http.MethodGet, "/api/tunnels/s2/status", "client-token")
	if rec.Code != 403 {
		t.Fatalf("other status got %d", rec.Code)
	}
	rec = do(h, http.MethodGet, "/api/tunnels", "client-token")
	if rec.Code != 401 {
		t.Fatalf("client list got %d", rec.Code)
	}
}

func TestAdminCanListAndClose(t *testing.T) {
	reg, _, _, h := setup(t, false)
	rec := do(h, http.MethodGet, "/api/status", "admin-token")
	if rec.Code != 200 {
		t.Fatalf("status got %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["version"] != float64(1) {
		t.Fatalf("body = %v", body)
	}
	rec = do(h, http.MethodGet, "/api/tunnels", "admin-token")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "s1") {
		t.Fatalf("list got %d %s", rec.Code, rec.Body.String())
	}
	rec = do(h, http.MethodDelete, "/api/tunnels/s1", "admin-token")
	if rec.Code != 204 {
		t.Fatalf("delete got %d", rec.Code)
	}
	if _, ok := reg.Get("s1"); ok {
		t.Fatal("sesi tidak dihapus")
	}
}
