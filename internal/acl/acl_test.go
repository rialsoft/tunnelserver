package acl

import (
	"net"
	"net/http/httptest"
	"testing"
)

func TestBlacklistPrecedenceAndIPv6(t *testing.T) {
	m, err := NewMatcher([]string{"10.0.0.0/8", "2001:db8::/32"}, []string{"10.1.2.3/32"})
	if err != nil {
		t.Fatal(err)
	}
	if !m.Allowed(net.ParseIP("10.0.5.5")) {
		t.Fatal("whitelist harus mengizinkan")
	}
	if m.Allowed(net.ParseIP("10.1.2.3")) {
		t.Fatal("blacklist harus menang")
	}
	if !m.Allowed(net.ParseIP("2001:db8::1")) {
		t.Fatal("IPv6 harus cocok")
	}
	if m.Allowed(net.ParseIP("192.168.1.1")) {
		t.Fatal("di luar whitelist harus ditolak")
	}
}

func TestEmptyWhitelistAllowsAllExceptBlacklist(t *testing.T) {
	m, err := NewMatcher(nil, []string{"203.0.113.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	if !m.Allowed(net.ParseIP("8.8.8.8")) {
		t.Fatal("harus izin")
	}
	if m.Allowed(net.ParseIP("203.0.113.9")) {
		t.Fatal("harus tolak")
	}
}

func TestPublicIPTrustsProxyOnlyFromTrustedCIDR(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "198.51.100.10:1234"
	r.Header.Set("X-Forwarded-For", "10.1.2.3, 4.5.6.7")
	trusted := []*net.IPNet{{IP: net.ParseIP("198.51.100.0"), Mask: net.CIDRMask(24, 32)}}
	if got := PublicIP(r, trusted); !got.Equal(net.ParseIP("10.1.2.3")) {
		t.Fatalf("got %v", got)
	}
	if got := PublicIP(r, nil); !got.Equal(net.ParseIP("198.51.100.10")) {
		t.Fatalf("got %v", got)
	}
}

func TestPublicIPMalformedRemoteAddr(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "not-an-address"
	r.Header.Set("X-Forwarded-For", "10.1.2.3")
	if got := PublicIP(r, nil); got != nil {
		t.Fatalf("got %v", got)
	}
}

func TestNewMatcherRejectsBadCIDR(t *testing.T) {
	if _, err := NewMatcher([]string{"bad"}, nil); err == nil {
		t.Fatal("harus error")
	}
	if _, err := NewMatcher(nil, []string{"10.0.0.1/99"}); err == nil {
		t.Fatal("harus error")
	}
}
