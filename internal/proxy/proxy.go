// Package proxy serves public HTTP ingress and forwards requests over tunnel
// sessions without buffering response bodies.
package proxy

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/rialsoft/tunnelserver/internal/acl"
	"github.com/rialsoft/tunnelserver/internal/config"
	"github.com/rialsoft/tunnelserver/internal/protocol"
	"github.com/rialsoft/tunnelserver/internal/ratelimit"
	"github.com/rialsoft/tunnelserver/internal/tunnel"
)

// Metrics is the minimal metrics surface the proxy depends on.
type Metrics interface {
	IncRequest(status string)
	ObserveDuration(d time.Duration)
	AddBytes(dir string, n int64)
	IncBlocked(reason string)
}

// Optional richer interfaces implemented by the Prometheus-backed Metrics.
type labeledMetrics interface {
	IncRequestWithLabels(tunnelID, route, status string)
}
type labeledDuration interface {
	ObserveDurationWithLabels(tunnelID, route string, d time.Duration)
}
type labeledBytes interface {
	AddBytesWithLabels(tunnelID, dir string, n int64)
}
type streamErrorCounter interface {
	IncStreamErrors()
}

func countStreamError(m Metrics) {
	if c, ok := m.(streamErrorCounter); ok {
		c.IncStreamErrors()
	}
}

type handler struct {
	reg     *tunnel.Registry
	acl     *acl.Matcher
	rl      *ratelimit.Registry
	m       Metrics
	log     *slog.Logger
	cfg     config.Config
	trusted []*net.IPNet
}

// NewHandler builds the public ingress handler.
func NewHandler(reg *tunnel.Registry, a *acl.Matcher, rl *ratelimit.Registry, m Metrics, log *slog.Logger, cfg config.Config) http.Handler {
	trusted := make([]*net.IPNet, 0, len(cfg.TrustedProxies))
	for _, s := range cfg.TrustedProxies {
		if _, n, err := net.ParseCIDR(s); err == nil {
			trusted = append(trusted, n)
		}
	}
	if log == nil {
		log = slog.Default()
	}
	return &handler{reg: reg, acl: a, rl: rl, m: m, log: log, cfg: cfg, trusted: trusted}
}

var hopByHop = map[string]bool{
	"Connection": true, "Keep-Alive": true, "Proxy-Authenticate": true,
	"Proxy-Authorization": true, "TE": true, "Trailer": true,
	"Transfer-Encoding": true, "Upgrade": true,
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	ip := acl.PublicIP(r, h.trusted)
	if ip == nil || !h.acl.Allowed(ip) {
		h.m.IncBlocked("acl")
		finish(h, nil, protocol.RouteSpec{}, http.StatusForbidden, started, 0, 0)
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	session, route, ok := h.reg.Match(r.URL.Path)
	if !ok {
		finish(h, nil, protocol.RouteSpec{}, http.StatusNotFound, started, 0, 0)
		http.NotFound(w, r)
		return
	}

	ipKey := ""
	if ip != nil {
		ipKey = ip.String()
	}
	allowed, retry := h.rl.Allow(ipKey, session.ID, route.Prefix)
	if !allowed {
		h.m.IncBlocked("rate_limit")
		finish(h, session, route, http.StatusTooManyRequests, started, 0, 0)
		seconds := int64(math.Ceil(retry.Seconds()))
		if seconds < 1 {
			seconds = 1
		}
		w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
		http.Error(w, "rate limited", http.StatusTooManyRequests)
		return
	}
	if !session.IsOnline() {
		finish(h, session, route, http.StatusBadGateway, started, 0, 0)
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}

	// Kirim path publik apa adanya. Client melakukan StripPath berdasarkan
	// RouteSpec yang sama, sehingga ia bisa memilih rute dengan prefix asli.
	path := r.URL.Path
	hasBody := r.ContentLength != 0
	derivedScheme := "http"
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(h.cfg.BaseURL)), "https://") {
		derivedScheme = "https"
	}
	req := protocol.Message{
		V: protocol.Version, Type: protocol.TypeRequest,
		Method: r.Method, Path: path, RawQuery: r.URL.RawQuery,
		Headers: sanitizeRequestHeaders(r, ip, session.ID, acl.TrustedPeer(r, h.trusted), derivedScheme),
		HasBody: hasBody,
	}
	var body io.Reader
	var counter *countingReader
	if hasBody && r.Body != nil {
		// MaxBytesReader errors (instead of silently truncating) once the
		// configured request limit is exceeded.
		counter = &countingReader{r: http.MaxBytesReader(w, r.Body, h.cfg.Limits.MaxRequestBodyBytes)}
		body = counter
	}

	status, respHeaders, respBody, err := session.RoundTrip(r.Context(), req, body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			finish(h, session, route, http.StatusRequestEntityTooLarge, started, 0, 0)
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		var streamErr *tunnel.StreamError
		if errors.As(err, &streamErr) {
			countStreamError(h.m)
		}
		code := mapRoundTripError(err)
		h.log.Warn("tunnel round trip failed", "session", session.ID, "route", route.Prefix, "error", err)
		finish(h, session, route, code, started, 0, 0)
		http.Error(w, http.StatusText(code), code)
		return
	}

	if status < 100 || status > 999 {
		// Defense in depth: WriteHeader outside this range panics in net/http.
		h.log.Warn("invalid response status from client", "session", session.ID, "status", status)
		respBody.Close()
		finish(h, session, route, http.StatusBadGateway, started, 0, 0)
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	for k, values := range sanitizeResponseHeaders(respHeaders) {
		w.Header()[k] = values
	}
	w.WriteHeader(status)

	var written int64
	var failed bool
	buf := make([]byte, 32<<10)
	// Unlike io.LimitReader, this reader reports an error at the cap so an
	// oversized upstream response is not reported as a successful 200.
	limited := &cappedReader{r: respBody, limit: h.cfg.Limits.MaxResponseBodyBytes}
	for {
		n, readErr := limited.Read(buf)
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil {
				h.log.Warn("write response", "error", err)
				break
			}
			written += int64(n)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			h.log.Warn("read tunnel response", "error", readErr)
			var streamErr *tunnel.StreamError
			if errors.As(readErr, &streamErr) {
				countStreamError(h.m)
			}
			if errors.Is(readErr, errResponseBodyTooLarge) {
				failed = true
			}
			break
		}
	}
	respBody.Close()
	var requestBytes int64
	if counter != nil {
		requestBytes = counter.n
	}
	recordedStatus := status
	if failed {
		// Headers may already be on the wire, but do not report success.
		recordedStatus = http.StatusBadGateway
	}
	finish(h, session, route, recordedStatus, started, requestBytes, written)
}

func finish(h *handler, s *tunnel.Session, route protocol.RouteSpec, status int, started time.Time, reqBytes, respBytes int64) {
	code := strconv.Itoa(status)
	// Blocked requests can be rejected before a tunnel or route is known;
	// keep their labels empty instead of dereferencing a nil session.
	// Session IDs change on every reconnect, so using them here would create
	// a new Prometheus time series forever. The token label is already a
	// stable 8-hex hash, which keeps the label set bounded by configured
	// tokens rather than by reconnect count.
	tokenLabel, routePrefix := "", ""
	if s != nil {
		tokenLabel = s.TokenLabel
		routePrefix = route.Prefix
	}
	if lm, ok := h.m.(labeledMetrics); ok {
		lm.IncRequestWithLabels(tokenLabel, routePrefix, code)
	} else {
		h.m.IncRequest(code)
	}
	elapsed := time.Since(started)
	if lm, ok := h.m.(labeledDuration); ok {
		lm.ObserveDurationWithLabels(tokenLabel, routePrefix, elapsed)
	} else {
		h.m.ObserveDuration(elapsed)
	}
	if reqBytes > 0 {
		if lb, ok := h.m.(labeledBytes); ok {
			lb.AddBytesWithLabels(tokenLabel, "request", reqBytes)
		} else {
			h.m.AddBytes("request", reqBytes)
		}
	}
	if respBytes > 0 {
		if lb, ok := h.m.(labeledBytes); ok {
			lb.AddBytesWithLabels(tokenLabel, "response", respBytes)
		} else {
			h.m.AddBytes("response", respBytes)
		}
	}
}

// mapRoundTripError classifies failures by their sentinel errors. Message text
// is peer-controlled for stream errors, so it must never select a status code.
func mapRoundTripError(err error) int {
	var netErr net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, tunnel.ErrStreamTimeout):
		return http.StatusGatewayTimeout
	case errors.As(err, &netErr) && netErr.Timeout():
		// Socket read/write deadlines are real gateway timeouts. Classify by
		// net.Error.Timeout(), never by the text of the underlying error.
		return http.StatusGatewayTimeout
	case errors.Is(err, tunnel.ErrMaxStreams):
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadGateway
	}
}

func sanitizeRequestHeaders(r *http.Request, ip net.IP, sessionID string, trustProxy bool, derivedScheme string) http.Header {
	out := make(http.Header, len(r.Header)+4)
	for k, values := range r.Header {
		canonical := http.CanonicalHeaderKey(k)
		if hopByHop[canonical] || canonical == "Host" || canonical == "X-Forwarded-For" ||
			canonical == "X-Forwarded-Proto" || canonical == "X-Forwarded-Host" ||
			canonical == "X-Rayltunnel-Session" {
			continue
		}
		for _, v := range values {
			out.Add(canonical, v)
		}
	}
	if ip != nil {
		out.Set("X-Forwarded-For", ip.String())
	}
	// A caller-controlled X-Forwarded-Proto must never choose the scheme
	// advertised to the upstream app unless the TCP peer is trusted.
	proto := derivedScheme
	if trustProxy {
		if incoming := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); incoming != "" {
			proto = strings.TrimSpace(strings.Split(incoming, ",")[0])
		}
	}
	out.Set("X-Forwarded-Proto", proto)
	out.Set("X-Forwarded-Host", r.Host)
	out.Set("X-Rayltunnel-Session", sessionID)
	return out
}

func sanitizeResponseHeaders(src http.Header) http.Header {
	out := make(http.Header, len(src))
	for k, values := range src {
		canonical := http.CanonicalHeaderKey(k)
		if hopByHop[canonical] || canonical == "Content-Length" {
			continue
		}
		for _, v := range values {
			out.Add(canonical, v)
		}
	}
	return out
}

var errResponseBodyTooLarge = errors.New("response body exceeds configured limit")

// cappedReader reads at most limit bytes and returns an error as soon as the
// underlying reader has more data. It can return one final short read with
// the error, so callers write only the bytes below the cap.
type cappedReader struct {
	r     io.Reader
	limit int64
	read  int64
}

func (c *cappedReader) Read(p []byte) (int, error) {
	budget := c.limit + 1 - c.read
	if budget <= 0 {
		return 0, errResponseBodyTooLarge
	}
	if int64(len(p)) > budget {
		p = p[:budget]
	}
	n, err := c.r.Read(p)
	c.read += int64(n)
	if c.read > c.limit {
		return n - 1, errResponseBodyTooLarge
	}
	return n, err
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
