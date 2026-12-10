package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const validHash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func withValidTokens(c *Config) {
	c.TokenHashes = []string{validHash}
	c.AdminTokenHash = validHash
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":8080" || c.AdminListen != "127.0.0.1:9090" {
		t.Fatalf("%+v", c)
	}
	if c.Limits.MaxStreams != 32 || c.PingInterval != 30*time.Second {
		t.Fatalf("%+v", c.Limits)
	}
	if c.PongWait != 60*time.Second || c.StreamIdleTimeout != 120*time.Second {
		t.Fatalf("%+v", c)
	}
	if c.Limits.MaxRequestBodyBytes != 33554432 || c.Limits.MaxResponseBodyBytes != 67108864 {
		t.Fatalf("%+v", c.Limits)
	}
	if c.AllowNonLoopbackTargets {
		t.Fatalf("default harus loopback-only")
	}
}

func TestEnvOverridesYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	data := "listen: \":9000\"\nadmin_listen: \"127.0.0.1:9091\"\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RAYLTUNNEL_LISTEN", ":9100")
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":9100" {
		t.Fatalf("got %q", c.Listen)
	}
	if c.AdminListen != "127.0.0.1:9091" {
		t.Fatalf("got %q", c.AdminListen)
	}
}

func TokenHashesFromEnv(t *testing.T) {
	t.Helper()
	t.Setenv("RAYLTUNNEL_TOKEN_HASHES", validHash)
	t.Setenv("RAYLTUNNEL_ADMIN_TOKEN_HASH", validHash)
}

func TestEnvTokenHashes(t *testing.T) {
	TokenHashesFromEnv(t)
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.TokenHashes) != 1 || c.TokenHashes[0] != validHash {
		t.Fatalf("got %+v", c.TokenHashes)
	}
	if c.AdminTokenHash != validHash {
		t.Fatalf("got %q", c.AdminTokenHash)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestPartialNestedYAMLKeepsDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	data := `limits:
  max_streams: 64
rate_limit:
  per_tunnel_burst: 7
acl:
  blacklist:
    - "203.0.113.0/24"
`
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Limits.MaxStreams != 64 {
		t.Fatalf("max_streams = %d", c.Limits.MaxStreams)
	}
	if c.Limits.MaxRequestBodyBytes != 33554432 || c.Limits.MaxResponseBodyBytes != 67108864 {
		t.Fatalf("byte limits were zeroed: %+v", c.Limits)
	}
	if c.RateLimit.PerTunnelBurst != 7 || c.RateLimit.GlobalPerIPRate != 100 ||
		c.RateLimit.GlobalPerIPBurst != 200 || c.RateLimit.PerTunnelRate != 50 {
		t.Fatalf("partial rate_limit zeroed defaults: %+v", c.RateLimit)
	}
	if len(c.ACL.Blacklist) != 1 || c.ACL.Blacklist[0] != "203.0.113.0/24" {
		t.Fatalf("acl = %+v", c.ACL)
	}
	withValidTokens(&c)
	if err := c.Validate(); err != nil {
		t.Fatalf("partial config must remain valid: %v", err)
	}
}

func TestValidateRejectsBadValues(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"empty token hash", func(c *Config) { c.TokenHashes = nil }},
		{"malformed token hash", func(c *Config) { c.TokenHashes = []string{"plaintext"} }},
		{"bad CIDR", func(c *Config) { c.ACL.Blacklist = []string{"not-a-cidr"} }},
		{"zero burst", func(c *Config) { c.RateLimit.PerTunnelBurst = 0 }},
		{"negative rate", func(c *Config) { c.RateLimit.GlobalPerIPRate = -1 }},
		{"zero ping interval", func(c *Config) { c.PingInterval = 0 }},
		{"zero max streams", func(c *Config) { c.Limits.MaxStreams = 0 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := Default()
			withValidTokens(&c)
			tc.mutate(&c)
			if c.Validate() == nil {
				t.Errorf("%s harus ditolak", tc.name)
			}
		})
	}
}

func TestValidateRejectsNonLoopbackAdminListen(t *testing.T) {
	for _, addr := range []string{":9090", "0.0.0.0:9090", "192.168.1.10:9090", "[::]:9090"} {
		c := Default()
		withValidTokens(&c)
		c.AdminListen = addr
		if err := c.Validate(); err == nil {
			t.Errorf("admin_listen %q harus ditolak", addr)
		}
	}
	for _, addr := range []string{"127.0.0.1:9090", "127.42.0.1:9090", "[::1]:9090", "localhost:9090"} {
		c := Default()
		withValidTokens(&c)
		c.AdminListen = addr
		if err := c.Validate(); err != nil {
			t.Errorf("admin_listen %q harus diterima: %v", addr, err)
		}
	}
}

func TestValidateAcceptsValidConfig(t *testing.T) {
	c := Default()
	withValidTokens(&c)
	c.ACL.Whitelist = []string{"10.0.0.0/8", "2001:db8::/32"}
	c.TrustedProxies = []string{"127.0.0.1/32"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestExampleConfigIsValid(t *testing.T) {
	path := filepath.Join("..", "..", "config.example.yaml")
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(c.BaseURL, "http") {
		t.Fatalf("base_url = %q", c.BaseURL)
	}
}
