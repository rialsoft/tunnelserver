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

// PublicIP returns the client IP for a request. X-Forwarded-For is trusted
// only when RemoteAddr falls inside one of the trusted CIDRs.
func PublicIP(r *http.Request, trusted []*net.IPNet) net.IP {
	if r == nil {
		return nil
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	remote := net.ParseIP(strings.TrimSpace(host))
	if remote == nil {
		return nil
	}
	for _, n := range trusted {
		if n != nil && n.Contains(remote) {
			if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
				first := strings.TrimSpace(strings.Split(xff, ",")[0])
				if ip := net.ParseIP(first); ip != nil {
					return ip
				}
			}
			break
		}
	}
	return remote
}
