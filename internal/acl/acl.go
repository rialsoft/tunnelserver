// Package acl matches public IPs against CIDR allow/deny lists.
package acl

import (
	"fmt"
	"net"
	"net/http"
	"strings"
)

// Matcher applies a blacklist first, then an optional whitelist.
type Matcher struct {
	whitelist []*net.IPNet
	blacklist []*net.IPNet
}

// NewMatcher parses CIDR strings into a Matcher.
func NewMatcher(whitelist, blacklist []string) (*Matcher, error) {
	m := &Matcher{}
	var err error
	if m.whitelist, err = parseCIDRs(whitelist); err != nil {
		return nil, fmt.Errorf("whitelist: %w", err)
	}
	if m.blacklist, err = parseCIDRs(blacklist); err != nil {
		return nil, fmt.Errorf("blacklist: %w", err)
	}
	return m, nil
}

func parseCIDRs(items []string) ([]*net.IPNet, error) {
	out := make([]*net.IPNet, 0, len(items))
	for _, s := range items {
		_, n, err := net.ParseCIDR(strings.TrimSpace(s))
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %q: %w", s, err)
		}
		out = append(out, n)
	}
	return out, nil
}

// Allowed reports whether ip passes the ACL. An empty whitelist allows all
// IPs except those explicitly blacklisted.
func (m *Matcher) Allowed(ip net.IP) bool {
	if m == nil || ip == nil {
		return false
	}
	for _, n := range m.blacklist {
		if n.Contains(ip) {
			return false
		}
	}
	if len(m.whitelist) == 0 {
		return true
	}
	for _, n := range m.whitelist {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// TrustedPeer reports whether the request's TCP peer falls inside one of the
// trusted proxy CIDRs. Only then may forwarded headers be consulted.
func TrustedPeer(r *http.Request, trusted []*net.IPNet) bool {
	if r == nil {
		return false
	}
	remote := remoteIP(r)
	if remote == nil {
		return false
	}
	for _, n := range trusted {
		if n != nil && n.Contains(remote) {
			return true
		}
	}
	return false
}

func remoteIP(r *http.Request) net.IP {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	return net.ParseIP(strings.TrimSpace(host))
}

// PublicIP returns the client IP for a request. X-Forwarded-For is consulted
// only when the TCP peer is trusted. The chain is scanned from the RIGHT:
// reverse proxies append hops (and may append an attacker-supplied value as
// the leftmost entry), so the client is the rightmost entry that is not
// itself a trusted proxy. If every entry is trusted, the leftmost one is used.
func PublicIP(r *http.Request, trusted []*net.IPNet) net.IP {
	if r == nil {
		return nil
	}
	remote := remoteIP(r)
	if remote == nil {
		return nil
	}
	if !TrustedPeer(r, trusted) {
		return remote
	}
	xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For"))
	if xff == "" {
		return remote
	}
	chain := make([]net.IP, 0, strings.Count(xff, ",")+2)
	for _, entry := range strings.Split(xff, ",") {
		if ip := net.ParseIP(strings.TrimSpace(entry)); ip != nil {
			chain = append(chain, ip)
		}
	}
	// The TCP peer is the final hop and is known to be trusted.
	chain = append(chain, remote)
	for i := len(chain) - 1; i >= 0; i-- {
		if !contains(chain[i], trusted) {
			return chain[i]
		}
	}
	if len(chain) > 0 {
		return chain[0]
	}
	return remote
}

func contains(ip net.IP, cidrs []*net.IPNet) bool {
	for _, n := range cidrs {
		if n != nil && n.Contains(ip) {
			return true
		}
	}
	return false
}
