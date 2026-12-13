// Command tunnelserver serves authenticated WebSocket tunnels and public HTTP
// ingress. TLS is expected to be terminated by an external reverse proxy.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelserver/internal/acl"
	"github.com/rialsoft/tunnelserver/internal/auth"
	"github.com/rialsoft/tunnelserver/internal/config"
	"github.com/rialsoft/tunnelserver/internal/metrics"
	"github.com/rialsoft/tunnelserver/internal/protocol"
	"github.com/rialsoft/tunnelserver/internal/proxy"
	"github.com/rialsoft/tunnelserver/internal/ratelimit"
	"github.com/rialsoft/tunnelserver/internal/server"
	"github.com/rialsoft/tunnelserver/internal/tunnel"
)

// version is overridden at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	configPath := flag.String("config", "", "path to YAML configuration file")
	hashToken := flag.String("hash", "", "print a salted SHA-256 hash for TOKEN and exit")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(version)
		return
	}
	if *hashToken != "" {
		printHash(*hashToken)
		return
	}
	if err := run(*configPath); err != nil {
		slog.Error("tunnelserver stopped", "error", err)
		os.Exit(1)
	}
}

func printHash(token string) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		fmt.Fprintln(os.Stderr, "random source unavailable:", err)
		os.Exit(1)
	}
	fmt.Println(auth.HashToken(token, salt))
}

func run(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return fmt.Errorf("invalid log_level: %w", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)
	logger.Info("starting tunnelserver", "version", version, "listen", cfg.Listen, "admin", cfg.AdminListen)

	clientStore, err := auth.NewStore(cfg.TokenHashes)
	if err != nil {
		return fmt.Errorf("client tokens: %w", err)
	}
	adminStore, err := auth.NewStore([]string{cfg.AdminTokenHash})
	if err != nil {
		return fmt.Errorf("admin token: %w", err)
	}
	aclMatcher, err := acl.NewMatcher(cfg.ACL.Whitelist, cfg.ACL.Blacklist)
	if err != nil {
		return fmt.Errorf("acl: %w", err)
	}

	limiter := ratelimit.NewRegistry(cfg.RateLimit)
	defer limiter.Stop()
	m := metrics.New()
	reg := tunnel.NewRegistry(!cfg.AllowNonLoopbackTargets)
	m.SetActiveTunnels(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	env := &api{
		cfg: cfg, clientStore: clientStore, adminStore: adminStore,
		m: m, reg: reg, logger: logger, ctx: ctx,
	}
	// Client tokens may read only own status on the public listener; the
	// admin listener accepts the admin token exclusively.
	publicAPI := server.NewHandler(reg, m, adminStore, clientStore, time.Now(), true)
	adminAPI := server.NewHandler(reg, m, adminStore, clientStore, time.Now(), false)

	publicMux := newPublicMux(env, publicAPI, aclMatcher, limiter)
	adminMux := newAdminMux(adminAPI, m)

	publicSrv := &http.Server{
		Addr: cfg.Listen, Handler: publicMux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	adminSrv := &http.Server{
		Addr: cfg.AdminListen, Handler: adminMux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	serveErr := make(chan error, 2)
	go func() {
		logger.Info("public listener ready", "addr", cfg.Listen)
		if err := publicSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("public listener: %w", err)
		}
	}()
	go func() {
		logger.Info("admin listener ready", "addr", cfg.AdminListen)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("admin listener: %w", err)
		}
	}()

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case runErr = <-serveErr:
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := publicSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("public shutdown", "error", err)
	}
	if err := adminSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("admin shutdown", "error", err)
	}
	for _, s := range reg.List() {
		reg.Remove(s.ID)
		s.Close()
	}
	m.SetActiveTunnels(0)
	return runErr
}

// newPublicMux wires the internet-facing listener. Prometheus metrics reveal
// session IDs, route prefixes and traffic volume, so they are served only by
// the admin listener. The explicit NotFound keeps that guarantee independent
// of the catch-all proxy handler.
func newPublicMux(env *api, publicAPI http.Handler, aclMatcher *acl.Matcher, limiter *ratelimit.Registry) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc(protocol.ControlPath, env.handleWS)
	mux.Handle("GET /api/tunnels/{id}/status", publicAPI)
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	mux.Handle("/", proxy.NewHandler(env.reg, aclMatcher, limiter, env.m, env.logger, env.cfg))
	return mux
}

// newAdminMux wires the loopback-only listener used by operators.
func newAdminMux(adminAPI http.Handler, m *metrics.Metrics) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/api/", adminAPI)
	mux.Handle("/metrics", m.Handler())
	return mux
}

type api struct {
	cfg         config.Config
	clientStore *auth.Store
	adminStore  *auth.Store
	m           *metrics.Metrics
	reg         *tunnel.Registry
	logger      *slog.Logger
	ctx         context.Context
}

func (a *api) handleWS(w http.ResponseWriter, r *http.Request) {
	if !originAllowed(r, a.cfg.AllowedOrigins) {
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return
	}
	header := r.Header.Get("Authorization")
	ok, label := a.clientStore.VerifyBearer(header)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	upgrader := websocket.Upgrader{
		Subprotocols: []string{protocol.Subprotocol},
		CheckOrigin: func(r *http.Request) bool {
			return originAllowed(r, a.cfg.AllowedOrigins)
		},
	}
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		a.logger.Warn("websocket upgrade failed", "error", err)
		return
	}
	defer ws.Close()
	// Bound the socket reader before reading the register frame: decoding
	// alone would only reject a huge frame after it was fully buffered.
	ws.SetReadLimit(protocol.MaxControlFrameBytes + protocol.IDBytes)
	if ws.Subprotocol() != protocol.Subprotocol {
		sendControlError(ws, "bad_protocol", "unsupported subprotocol")
		return
	}
	a.m.IncWSConnections()

	// The registration frame is read before the session pump starts, so there
	// is only one writer on the connection at any time.
	ws.SetReadDeadline(time.Now().Add(a.cfg.PongWait))
	register, err := protocol.ReadControl(ws)
	if err != nil || register.Type != protocol.TypeRegister {
		sendControlError(ws, "bad_request", "expected register frame")
		return
	}
	loopbackOnly := !a.cfg.AllowNonLoopbackTargets
	if err := tunnel.ValidateRoutes(register.Routes, loopbackOnly); err != nil {
		sendControlError(ws, "bad_routes", err.Error())
		return
	}

	id := newSessionID()
	s := tunnel.NewSession(id, label, register.Routes, ws)
	s.MaxStreams = a.cfg.Limits.MaxStreams
	s.PingInterval = a.cfg.PingInterval
	s.PongWait = a.cfg.PongWait
	s.IdleTimeout = a.cfg.StreamIdleTimeout
	s.Log = a.logger
	if err := a.reg.Add(s); err != nil {
		sendControlError(ws, "session_conflict", err.Error())
		return
	}
	baseURL := strings.TrimRight(a.cfg.BaseURL, "/")
	if err := protocol.WriteControl(ws, protocol.Message{
		V: protocol.Version, Type: protocol.TypeRegistered,
		SessionID: id, Routes: register.Routes, BaseURL: baseURL,
	}); err != nil {
		a.reg.Remove(id)
		a.m.SetActiveTunnels(a.reg.Count())
		return
	}
	a.m.SetActiveTunnels(a.reg.Count())
	a.logger.Info("tunnel registered", "session", id, "label", label, "routes", len(register.Routes))

	if err := s.Run(a.ctx); err != nil {
		a.logger.Info("tunnel ended", "session", id, "error", err)
	}
	// Keep the route registered briefly after disconnect: Match still finds
	// offline sessions, so public requests in this window get 502 (tunnel
	// unavailable) rather than 404 (route does not exist).
	time.AfterFunc(2*time.Second, func() {
		a.reg.Remove(id)
		a.m.SetActiveTunnels(a.reg.Count())
	})
}

func sendControlError(ws *websocket.Conn, code, message string) {
	_ = protocol.WriteControl(ws, protocol.Message{
		V: protocol.Version, Type: protocol.TypeError, Code: code, Message: message,
	})
}

func originAllowed(r *http.Request, allowed []string) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	if len(allowed) == 0 {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	for _, candidate := range allowed {
		if candidate == origin || candidate == u.Host || candidate == u.Hostname() {
			return true
		}
	}
	return false
}

func newSessionID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%016x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
