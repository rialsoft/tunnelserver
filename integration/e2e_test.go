// Package integration exercises the server and client binaries together over
// real WebSocket connections and public HTTP ingress.
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rialsoft/tunnelserver/internal/auth"
)

const (
	clientEnvVar   = "RAYLTUNNEL_CLIENT_DIR"
	defaultClient  = "../tunnelclient"
	e2eToken       = "e2e-client-token"
	e2eAdminToken  = "e2e-admin-token"
	e2eTokenSalt   = "0123456789abcdef"
	routePrefix    = "/local"
	helloJSON      = `{"message":"hello","count":2}`
	registrationTO = 15 * time.Second
)

// lockedBuffer collects child process output without racing its writer.
type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// serverRoot is the server repository root; go test runs from integration/.
func serverRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve server root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("server root %s has no go.mod: %v", root, err)
	}
	return root
}

// clientDir resolves the sibling client checkout. An explicit environment
// value must work; only an absent env var with a missing default may skip.
// Relative values are interpreted from the server repository root, matching
// CI, which checks the client out into tunnelclient/ at that root.
func clientDir(t *testing.T, root string) string {
	t.Helper()
	dir, explicit := os.LookupEnv(clientEnvVar)
	if !explicit {
		dir = defaultClient
	} else if strings.TrimSpace(dir) == "" {
		t.Fatalf("%s is set but empty", clientEnvVar)
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(root, dir)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("resolve client dir %q: %v", dir, err)
	}
	if _, err := os.Stat(filepath.Join(abs, "go.mod")); err != nil {
		if explicit {
			t.Fatalf("%s=%q has no go.mod: %v", clientEnvVar, dir, err)
		}
		t.Skipf("client checkout not found at %s; set %s to run this test", abs, clientEnvVar)
	}
	return abs
}

// buildBinary compiles one command package into the test's temporary directory.
func buildBinary(t *testing.T, dir, out string) string {
	t.Helper()
	absOut, err := filepath.Abs(out)
	if err != nil {
		t.Fatalf("resolve output %q: %v", out, err)
	}
	cmd := exec.Command("go", "build", "-o", absOut, "./cmd/"+filepath.Base(absOut))
	cmd.Dir = dir
	cmd.Env = os.Environ()
	if combined, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s in %s: %v\n%s", filepath.Base(absOut), dir, err, combined)
	}
	return absOut
}

// freePort briefly binds an ephemeral loopback port and releases it.
func freePort(t *testing.T) int {
	t.Helper()
	for attempt := 0; attempt < 10; attempt++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen for a free port: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		if err := ln.Close(); err != nil {
			continue
		}
		return port
	}
	t.Fatal("could not obtain a free loopback port")
	return 0
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}

// testEnv drops inherited RaylTunnel settings so a developer's shell cannot
// change the generated server configuration, and isolates the client state.
func testEnv(home string) []string {
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "RAYLTUNNEL_") || strings.HasPrefix(kv, "HOME=") {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "HOME="+home)
}

func startProcess(t *testing.T, cmd *exec.Cmd, logs *lockedBuffer) {
	t.Helper()
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", filepath.Base(cmd.Path), err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(os.Interrupt)
		}
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-done
		}
		if t.Failed() {
			t.Logf("%s output:\n%s", filepath.Base(cmd.Path), logs.String())
		}
	})
}

type serverOpts struct {
	perIPRate      float64
	perIPBurst     int
	perTunnelRate  float64
	perTunnelBurst int
	blacklist      []string
}

func defaultServerOpts() serverOpts {
	return serverOpts{
		perIPRate: 1000, perIPBurst: 1000,
		perTunnelRate: 1000, perTunnelBurst: 1000,
	}
}

type serverInstance struct {
	publicURL  string
	adminURL   string
	token      string
	adminToken string
	logs       *lockedBuffer
}

// writeServerConfig stores a YAML config with token hashes only: no raw token
// is ever written to disk.
func writeServerConfig(t *testing.T, dir string, opts serverOpts) (string, int, int) {
	t.Helper()
	publicPort, adminPort := freePort(t), freePort(t)
	if publicPort == adminPort {
		adminPort = freePort(t)
	}
	blacklist := " []"
	if len(opts.blacklist) > 0 {
		blacklist = ""
		for _, cidr := range opts.blacklist {
			blacklist += "\n    - " + fmt.Sprintf("%q", cidr)
		}
	}
	cfg := fmt.Sprintf(`listen: "127.0.0.1:%d"
admin_listen: "127.0.0.1:%d"
base_url: "http://127.0.0.1:%d"
log_level: "error"
admin_token_hash: %q
token_hashes:
  - %q
allowed_origins: []
trusted_proxies:
  - "127.0.0.1/32"
allow_non_loopback_targets: false
acl:
  whitelist: []
  blacklist:%s
rate_limit:
  global_per_ip_rate: %g
  global_per_ip_burst: %d
  per_tunnel_rate: %g
  per_tunnel_burst: %d
limits:
  max_request_body_bytes: 33554432
  max_response_body_bytes: 67108864
  max_streams: 32
ping_interval: 30s
pong_wait: 60s
stream_idle_timeout: 120s
`, publicPort, adminPort, publicPort,
		auth.HashToken(e2eAdminToken, []byte(e2eTokenSalt)),
		auth.HashToken(e2eToken, []byte(e2eTokenSalt)),
		blacklist, opts.perIPRate, opts.perIPBurst, opts.perTunnelRate, opts.perTunnelBurst)
	path := filepath.Join(dir, "server.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0600); err != nil {
		t.Fatalf("write server config: %v", err)
	}
	return path, publicPort, adminPort
}

// startServer launches one server binary and waits for both listeners.
func startServer(t *testing.T, serverBin, home string, opts serverOpts) *serverInstance {
	t.Helper()
	path, publicPort, adminPort := writeServerConfig(t, t.TempDir(), opts)
	inst := &serverInstance{
		publicURL:  fmt.Sprintf("http://127.0.0.1:%d", publicPort),
		adminURL:   fmt.Sprintf("http://127.0.0.1:%d", adminPort),
		token:      e2eToken,
		adminToken: e2eAdminToken,
		logs:       &lockedBuffer{},
	}
	cmd := exec.Command(serverBin, "-config", path)
	cmd.Env = testEnv(home)
	cmd.Stdout, cmd.Stderr = inst.logs, inst.logs
	startProcess(t, cmd, inst.logs)
	waitFor(t, 10*time.Second, "server listeners", func() bool {
		for _, target := range []string{inst.publicURL + "/metrics", inst.adminURL + "/api/status"} {
			req, err := http.NewRequest(http.MethodGet, target, nil)
			if err != nil {
				return false
			}
			req.Header.Set("Authorization", "Bearer "+inst.adminToken)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return false
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return false
			}
		}
		return true
	})
	return inst
}

// doGet performs an authenticated-or-public GET and reports the raw response.
func doGet(t *testing.T, url, token string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new GET %s: %v", url, err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read GET %s: %v", url, err)
	}
	return resp.StatusCode, resp.Header, body
}

func getOK(t *testing.T, url, token string) []byte {
	t.Helper()
	code, _, body := doGet(t, url, token)
	if code != http.StatusOK {
		t.Fatalf("GET %s: status %d, want 200; body: %s", url, code, body)
	}
	return body
}

// registeredSessionID waits until the admin API reports an online tunnel.
func registeredSessionID(t *testing.T, inst *serverInstance) string {
	t.Helper()
	var id string
	waitFor(t, registrationTO, "client tunnel registration", func() bool {
		body := getOK(t, inst.adminURL+"/api/tunnels", inst.adminToken)
		var list struct {
			Tunnels []struct {
				ID     string `json:"id"`
				Online bool   `json:"online"`
			} `json:"tunnels"`
		}
		if err := json.Unmarshal(body, &list); err != nil {
			return false
		}
		for _, tunnel := range list.Tunnels {
			if tunnel.Online {
				id = tunnel.ID
				return true
			}
		}
		return false
	})
	return id
}

// startClient connects a client binary to inst, mapping routePrefix to target.
func startClient(t *testing.T, clientBin string, inst *serverInstance, target, home string) string {
	t.Helper()
	logs := &lockedBuffer{}
	cmd := exec.Command(clientBin, "connect",
		"-server", inst.publicURL,
		"-token", inst.token,
		"-route", routePrefix+"="+target+":true",
		"-log-level", "error")
	cmd.Env = testEnv(home)
	cmd.Stdout, cmd.Stderr = logs, logs
	startProcess(t, cmd, logs)
	id := registeredSessionID(t, inst)
	waitFor(t, registrationTO, "client session state file", func() bool {
		_, err := os.Stat(filepath.Join(home, ".rayltunnel", "session.json"))
		return err == nil
	})
	return id
}

// backend serves the JSON and streaming endpoints reached through the tunnel.
func backend(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/hello", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, helloJSON)
	})
	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "flushing unsupported", http.StatusInternalServerError)
			return
		}
		for i := 0; i < 3; i++ {
			_, _ = fmt.Fprintf(w, "data: %d\n\n", i)
			flusher.Flush()
			time.Sleep(20 * time.Millisecond)
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestEndToEndTunnel(t *testing.T) {
	root := serverRoot(t)
	clientRoot := clientDir(t, root)
	tmp := t.TempDir()
	home := filepath.Join(tmp, "home")
	if err := os.MkdirAll(home, 0700); err != nil {
		t.Fatalf("create home: %v", err)
	}
	serverBin := buildBinary(t, root, filepath.Join(tmp, "tunnelserver"))
	clientBin := buildBinary(t, clientRoot, filepath.Join(tmp, "tunnelclient"))

	inst := startServer(t, serverBin, home, defaultServerOpts())
	upstream := backend(t)
	sessionID := startClient(t, clientBin, inst, upstream.URL, home)

	t.Run("HTTPProxy", func(t *testing.T) {
		body := getOK(t, inst.publicURL+routePrefix+"/hello", "")
		if string(body) != helloJSON {
			t.Fatalf("proxied body = %q, want %q", body, helloJSON)
		}
	})

	t.Run("SSE", func(t *testing.T) {
		code, header, body := doGet(t, inst.publicURL+routePrefix+"/stream", "")
		if code != http.StatusOK {
			t.Fatalf("GET stream: status %d, want 200; body: %s", code, body)
		}
		if got := header.Get("Content-Type"); !strings.Contains(got, "text/event-stream") {
			t.Fatalf("Content-Type = %q, want text/event-stream", got)
		}
		lastIndex := -1
		for _, event := range []string{"data: 0", "data: 1", "data: 2"} {
			index := strings.Index(string(body), event)
			if index < 0 {
				t.Fatalf("stream body %q is missing %q", body, event)
			}
			if index <= lastIndex {
				t.Fatalf("stream events out of order in %q: %q followed %q", body, event, event)
			}
			lastIndex = index
		}
	})

	t.Run("Status", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, clientBin, "status",
			"-server", inst.publicURL, "-token", inst.token)
		cmd.Env = testEnv(home)
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("tunnelclient status: %v\n%s", err, output)
		}
		if !strings.Contains(string(output), sessionID) {
			t.Fatalf("status output %q does not contain registered session %q", output, sessionID)
		}
	})

	t.Run("Metrics", func(t *testing.T) {
		body := getOK(t, inst.publicURL+"/metrics", "")
		for _, name := range []string{
			"rayltunnel_tunnels_active",
			"rayltunnel_requests_total",
			"rayltunnel_ws_connections_total",
		} {
			if !strings.Contains(string(body), name) {
				t.Fatalf("/metrics is missing %q", name)
			}
		}
	})

	t.Run("ACLDenied", func(t *testing.T) {
		opts := defaultServerOpts()
		opts.blacklist = []string{"127.0.0.1/32"}
		denied := startServer(t, serverBin, home, opts)
		code, _, body := doGet(t, denied.publicURL+routePrefix+"/hello", "")
		if code != http.StatusForbidden {
			t.Fatalf("GET with blacklisted client IP: status %d, want 403; body: %s", code, body)
		}
	})

	t.Run("RateLimited", func(t *testing.T) {
		opts := defaultServerOpts()
		opts.perIPRate, opts.perIPBurst = 1, 1
		limited := startServer(t, serverBin, home, opts)
		startClient(t, clientBin, limited, upstream.URL, home)

		code, _, body := doGet(t, limited.publicURL+routePrefix+"/hello", "")
		if code != http.StatusOK {
			t.Fatalf("first GET: status %d, want 200; body: %s", code, body)
		}
		code, header, body := doGet(t, limited.publicURL+routePrefix+"/hello", "")
		if code != http.StatusTooManyRequests {
			t.Fatalf("second GET: status %d, want 429; body: %s", code, body)
		}
		if retryAfter := header.Get("Retry-After"); retryAfter == "" {
			t.Fatal("429 response has no Retry-After header")
		}
	})
}
