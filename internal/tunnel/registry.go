// Package tunnel holds live client sessions and public route matching.
package tunnel

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelserver/internal/protocol"
)

// stream is one in-flight public request/response pair.
type stream struct {
	id      uint64
	start   chan streamStart
	data    chan []byte
	errs    chan error
	last    time.Time
	started bool // guarded by Session.mu: a response_start was already delivered
}

type streamStart struct {
	status int
	header http.Header
	err    error
}

// outFrame is either a JSON control message or a binary chunk, written by the
// session's single writer goroutine in enqueue order.
type outFrame struct {
	msg   *protocol.Message
	chunk []byte
}

// Session is a single authenticated client WebSocket connection.
type Session struct {
	ID         string
	TokenLabel string
	Routes     []protocol.RouteSpec

	// Tunable timing/limits; NewSession supplies defaults and tests may adjust.
	MaxStreams   int
	PingInterval time.Duration
	PongWait     time.Duration
	IdleTimeout  time.Duration
	// DeliveryTimeout bounds how long the single reader waits on one
	// stream's backpressure before disconnecting the session.
	DeliveryTimeout time.Duration
	WriteWait       time.Duration
	Log             *slog.Logger

	mu        sync.Mutex
	ws        *websocket.Conn
	streams   map[uint64]*stream
	writeCh   chan outFrame
	closed    chan struct{}
	closeErr  error
	online    bool
	closeOnce sync.Once
}

// NewSession creates a session. ws may be nil for registry-only tests.
func NewSession(id, tokenLabel string, routes []protocol.RouteSpec, ws *websocket.Conn) *Session {
	cp := append([]protocol.RouteSpec(nil), routes...)
	return &Session{
		ID:              id,
		TokenLabel:      tokenLabel,
		Routes:          cp,
		MaxStreams:      32,
		PingInterval:    30 * time.Second,
		PongWait:        60 * time.Second,
		IdleTimeout:     120 * time.Second,
		DeliveryTimeout: 2 * time.Second,
		WriteWait:       10 * time.Second,
		Log:             slog.Default(),
		ws:              ws,
		streams:         make(map[uint64]*stream),
		writeCh:         make(chan outFrame, 128),
		closed:          make(chan struct{}),
	}
}

// SetOnline marks the session available for route matching.
func (s *Session) SetOnline(v bool) {
	s.mu.Lock()
	s.online = v
	s.mu.Unlock()
}

// IsOnline reports whether the session can serve requests.
func (s *Session) IsOnline() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.online && s.closeErr == nil
}

// ActiveStreams reports the number of in-flight streams.
func (s *Session) ActiveStreams() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.streams)
}

// Registry maps session IDs and public prefixes to live sessions.
type Registry struct {
	mu           sync.RWMutex
	sessions     map[string]*Session
	loopbackOnly bool
}

// NewRegistry creates an empty registry.
func NewRegistry(loopbackOnly bool) *Registry {
	return &Registry{sessions: make(map[string]*Session), loopbackOnly: loopbackOnly}
}

// Add registers a session; duplicate IDs are rejected.
func (r *Registry) Add(s *Session) error {
	if s == nil || s.ID == "" {
		return fmt.Errorf("invalid session")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.sessions[s.ID]; exists {
		return fmt.Errorf("duplicate session id %q", s.ID)
	}
	r.sessions[s.ID] = s
	return nil
}

// Get returns a session by ID.
func (r *Registry) Get(id string) (*Session, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.sessions[id]
	return s, ok
}

// Remove unregisters a session by ID.
func (r *Registry) Remove(id string) {
	r.mu.Lock()
	delete(r.sessions, id)
	r.mu.Unlock()
}

// Count reports the number of registered sessions.
func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.sessions)
}

// List returns a snapshot of all registered sessions.
func (r *Registry) List() []*Session {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Session, 0, len(r.sessions))
	for _, s := range r.sessions {
		out = append(out, s)
	}
	return out
}

// Match returns the registered session with the longest matching route prefix.
// Offline sessions are kept matchable briefly after disconnect so the proxy can
// answer 502 instead of 404 during that grace period; callers must check
// Session.IsOnline before attempting a round trip.
func (r *Registry) Match(path string) (*Session, protocol.RouteSpec, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var best *Session
	var bestRoute protocol.RouteSpec
	bestLen := -1
	for _, s := range r.sessions {
		for _, route := range s.Routes {
			if !matchPrefix(path, route.Prefix) {
				continue
			}
			if len(route.Prefix) > bestLen {
				best = s
				bestRoute = route
				bestLen = len(route.Prefix)
			}
		}
	}
	return best, bestRoute, bestLen >= 0
}

func matchPrefix(path, prefix string) bool {
	if prefix == "" || path == "" {
		return false
	}
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	return path == prefix || path[len(prefix)] == '/'
}

// ValidateRoutes checks prefixes and targets before a session registers.
func ValidateRoutes(routes []protocol.RouteSpec, loopbackOnly bool) error {
	seen := make(map[string]bool, len(routes))
	for _, route := range routes {
		if err := validatePrefix(route.Prefix); err != nil {
			return err
		}
		if seen[route.Prefix] {
			return fmt.Errorf("duplicate route prefix %q", route.Prefix)
		}
		seen[route.Prefix] = true
		u, err := url.Parse(route.Target)
		if err != nil {
			return fmt.Errorf("invalid target %q: %w", route.Target, err)
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("target must use http or https: %q", route.Target)
		}
		host := u.Hostname()
		if host == "" {
			return fmt.Errorf("target has no host: %q", route.Target)
		}
		if loopbackOnly && !isLoopbackHost(host) {
			return fmt.Errorf("non-loopback target rejected: %q", route.Target)
		}
	}
	return nil
}

func validatePrefix(p string) error {
	if p == "" || p[0] != '/' || p == "/" {
		return fmt.Errorf("prefix must start with / and not be /: %q", p)
	}
	if strings.HasSuffix(p, "/") && p != "/" {
		return fmt.Errorf("prefix must not end with /: %q", p)
	}
	if strings.Contains(p, "..") || strings.ContainsAny(p, "?#") {
		return fmt.Errorf("invalid prefix %q", p)
	}
	return nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
