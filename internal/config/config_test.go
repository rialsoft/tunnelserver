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
	t.Setenv("AITUNNEL_LISTEN", ":9100")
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
	t.Setenv("AITUNNEL_TOKEN_HASHES", validHash)
	t.Setenv("AITUNNEL_ADMIN_TOKEN_HASH", validHash)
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
