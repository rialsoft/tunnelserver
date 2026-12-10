// Package ratelimit implements keyed token-bucket rate limiting.
package ratelimit

import (
	"math"
	"sync"
	"time"

	"github.com/rialsoft/tunnelserver/internal/config"
)

const (
	cleanupInterval = time.Minute
	idleTimeout     = 10 * time.Minute
)

type bucket struct {
	tokens float64
	last   time.Time
	rate   float64
	burst  float64
}

func (b *bucket) allow(now time.Time) (bool, time.Duration) {
	if b.rate <= 0 || b.burst <= 0 {
		return true, 0
	}
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(b.burst, b.tokens+elapsed*b.rate)
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	seconds := (1 - b.tokens) / b.rate
	if seconds <= 0 {
		seconds = 1 / b.rate
	}
	return false, time.Duration(math.Ceil(seconds * float64(time.Second)))
}

// Registry holds independent buckets per public IP and per (session, route).
type Registry struct {
	mu       sync.Mutex
	cfg      config.RateLimitConfig
	global   map[string]*bucket
	tunnels  map[string]*bucket
	ticker   *time.Ticker
	stopOnce sync.Once
	done     chan struct{}
}

// NewRegistry starts a registry and its idle-bucket cleanup goroutine.
func NewRegistry(cfg config.RateLimitConfig) *Registry {
	r := &Registry{
		cfg:     cfg,
		global:  make(map[string]*bucket),
		tunnels: make(map[string]*bucket),
		ticker:  time.NewTicker(cleanupInterval),
		done:    make(chan struct{}),
	}
	go r.cleanup()
	return r
}

func (r *Registry) cleanup() {
	for {
		select {
		case <-r.ticker.C:
			now := time.Now()
			r.mu.Lock()
			for k, b := range r.global {
				if now.Sub(b.last) > idleTimeout {
					delete(r.global, k)
				}
			}
			for k, b := range r.tunnels {
				if now.Sub(b.last) > idleTimeout {
					delete(r.tunnels, k)
				}
			}
			r.mu.Unlock()
		case <-r.done:
			return
		}
	}
}

// Stop terminates the cleanup goroutine.
func (r *Registry) Stop() {
	r.stopOnce.Do(func() {
		r.ticker.Stop()
		close(r.done)
	})
}

// Allow checks the per-IP bucket first, then the per-tunnel bucket.
func (r *Registry) Allow(publicIP, sessionID, routePrefix string) (bool, time.Duration) {
	now := time.Now()
	gkey := "ip:" + publicIP
	tkey := sessionID + "\x00" + routePrefix

	r.mu.Lock()
	defer r.mu.Unlock()

	g, ok := r.global[gkey]
	if !ok {
		g = &bucket{
			rate:  r.cfg.GlobalPerIPRate,
			burst: float64(r.cfg.GlobalPerIPBurst),
			last:  now,
		}
		// A freshly created bucket starts full.
		g.tokens = g.burst
		r.global[gkey] = g
	}
	if allowed, retry := g.allow(now); !allowed {
		return false, retry
	}

	t, ok := r.tunnels[tkey]
	if !ok {
		t = &bucket{
			rate:   r.cfg.PerTunnelRate,
			burst:  float64(r.cfg.PerTunnelBurst),
			tokens: float64(r.cfg.PerTunnelBurst),
			last:   now,
		}
		r.tunnels[tkey] = t
	}
	return t.allow(now)
}
