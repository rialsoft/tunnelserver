package tunnel

import (
	"testing"

	"github.com/rialsoft/tunnelserver/internal/protocol"
)

func TestValidateRoutesRejectsNonLoopback(t *testing.T) {
	err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/x", Target: "http://192.168.1.1:80"}}, true)
	if err == nil {
		t.Fatal("harus ditolak")
	}
	if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:11434"}}, true); err != nil {
		t.Fatal(err)
	}
	if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/x", Target: "http://192.168.1.1:80"}}, false); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRoutesRejectsBadPrefix(t *testing.T) {
	for _, p := range []string{"ollama", "/a/../b", "/a?x=1", "/a#b", "/"} {
		if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: p, Target: "http://127.0.0.1:1"}}, true); err == nil {
			t.Errorf("%q harus ditolak", p)
		}
	}
}

func TestValidateRoutesRejectsTrailingSlash(t *testing.T) {
	if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/api/", Target: "http://127.0.0.1:1"}}, true); err == nil {
		t.Fatal("/api/ harus ditolak")
	}
	if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/api", Target: "http://127.0.0.1:1"}}, true); err != nil {
		t.Fatalf("/api harus diterima: %v", err)
	}
}

func TestValidateRoutesRejectsBadTargetAndDuplicates(t *testing.T) {
	bad := []string{"ftp://127.0.0.1:1", "://", "", "http://"}
	for _, target := range bad {
		if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/x", Target: target}}, true); err == nil {
			t.Errorf("target %q harus ditolak", target)
		}
	}
	routes := []protocol.RouteSpec{
		{Prefix: "/x", Target: "http://localhost:1"},
		{Prefix: "/x", Target: "http://[::1]:1"},
	}
	if err := ValidateRoutes(routes, true); err == nil {
		t.Fatal("prefix duplikat harus ditolak")
	}
	if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/x", Target: "http://[::1]:1"}}, true); err != nil {
		t.Fatal(err)
	}
}

func TestLongestPrefixMatch(t *testing.T) {
	reg := NewRegistry(true)
	s1 := NewSession("s1", "l1", []protocol.RouteSpec{{Prefix: "/api", Target: "http://127.0.0.1:1"}}, nil)
	s2 := NewSession("s2", "l2", []protocol.RouteSpec{{Prefix: "/api/v1", Target: "http://127.0.0.1:2"}}, nil)
	s1.SetOnline(true)
	s2.SetOnline(true)
	if err := reg.Add(s1); err != nil {
		t.Fatal(err)
	}
	if err := reg.Add(s2); err != nil {
		t.Fatal(err)
	}
	got, r, ok := reg.Match("/api/v1/chat")
	if !ok || got.ID != "s2" || r.Prefix != "/api/v1" {
		t.Fatalf("got %v %+v %v", got, r, ok)
	}
	got, r, ok = reg.Match("/api")
	if !ok || got.ID != "s1" || r.Prefix != "/api" {
		t.Fatalf("got %v %+v %v", got, r, ok)
	}
	if _, _, ok := reg.Match("/apiary"); ok {
		t.Fatal("/apiary tidak boleh cocok")
	}
	if _, _, ok := reg.Match("/nope"); ok {
		t.Fatal("harus miss")
	}
}

// TestOfflineSessionStillMatches memastikan rute tetap bisa ditemukan selama
// grace period setelah koneksi client putus, agar proxy dapat membalas 502.
func TestOfflineSessionStillMatches(t *testing.T) {
	reg := NewRegistry(true)
	s := NewSession("s1", "l1", []protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:1"}}, nil)
	s.SetOnline(false)
	if err := reg.Add(s); err != nil {
		t.Fatal(err)
	}
	got, route, ok := reg.Match("/x")
	if !ok || got != s || route.Prefix != "/x" {
		t.Fatalf("sesi offline harus tetap cocok: got %v %+v %v", got, route, ok)
	}
}

func TestRegistryLifecycle(t *testing.T) {
	reg := NewRegistry(true)
	s := NewSession("s1", "l1", nil, nil)
	if err := reg.Add(s); err != nil {
		t.Fatal(err)
	}
	if err := reg.Add(NewSession("s1", "l2", nil, nil)); err == nil {
		t.Fatal("ID duplikat harus ditolak")
	}
	if reg.Count() != 1 {
		t.Fatalf("count = %d", reg.Count())
	}
	if got, ok := reg.Get("s1"); !ok || got != s {
		t.Fatalf("got %v %v", got, ok)
	}
	if len(reg.List()) != 1 {
		t.Fatalf("list = %d", len(reg.List()))
	}
	reg.Remove("s1")
	if reg.Count() != 0 {
		t.Fatalf("count = %d", reg.Count())
	}
}
