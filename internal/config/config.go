// Package config loads and validates tunnelserver configuration.
package config

import (
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ACLConfig holds IP allow/deny CIDR lists.
type ACLConfig struct {
	Whitelist []string `yaml:"whitelist"`
	Blacklist []string `yaml:"blacklist"`
}

// RateLimitConfig holds token-bucket parameters for the two limiter scopes.
type RateLimitConfig struct {
	GlobalPerIPRate  float64 `yaml:"global_per_ip_rate"`
	GlobalPerIPBurst int     `yaml:"global_per_ip_burst"`
	PerTunnelRate    float64 `yaml:"per_tunnel_rate"`
	PerTunnelBurst   int     `yaml:"per_tunnel_burst"`
}

// LimitsConfig holds body and concurrency limits.
type LimitsConfig struct {
	MaxRequestBodyBytes  int64 `yaml:"max_request_body_bytes"`
	MaxResponseBodyBytes int64 `yaml:"max_response_body_bytes"`
	MaxStreams           int   `yaml:"max_streams"`
}

// Config is the complete tunnelserver configuration.
type Config struct {
	Listen                  string          `yaml:"listen"`
	AdminListen             string          `yaml:"admin_listen"`
	AdminTokenHash          string          `yaml:"admin_token_hash"`
	TokenHashes             []string        `yaml:"token_hashes"`
	BaseURL                 string          `yaml:"base_url"`
	AllowedOrigins          []string        `yaml:"allowed_origins"`
	TrustedProxies          []string        `yaml:"trusted_proxies"`
	AllowNonLoopbackTargets bool            `yaml:"allow_non_loopback_targets"`
	ACL                     ACLConfig       `yaml:"acl"`
	RateLimit               RateLimitConfig `yaml:"rate_limit"`
	Limits                  LimitsConfig    `yaml:"limits"`
	PingInterval            time.Duration   `yaml:"ping_interval"`
	PongWait                time.Duration   `yaml:"pong_wait"`
	StreamIdleTimeout       time.Duration   `yaml:"stream_idle_timeout"`
	LogLevel                string          `yaml:"log_level"`
}

// Default returns a configuration populated with the documented defaults.
func Default() Config {
	return Config{
		Listen:      ":8080",
		AdminListen: "127.0.0.1:9090",
		BaseURL:     "http://localhost:8080",
		ACL:         ACLConfig{},
		RateLimit: RateLimitConfig{
			GlobalPerIPRate:  100,
			GlobalPerIPBurst: 200,
			PerTunnelRate:    50,
			PerTunnelBurst:   100,
		},
		Limits: LimitsConfig{
			MaxRequestBodyBytes:  33554432,
			MaxResponseBodyBytes: 67108864,
			MaxStreams:           32,
		},
		PingInterval:      30 * time.Second,
		PongWait:          60 * time.Second,
		StreamIdleTimeout: 120 * time.Second,
		LogLevel:          "info",
	}
}

// rawConfig uses pointers so that only keys actually present in YAML overwrite
// the defaults already stored in Config. Durations are decoded as strings.
// Nested structs also use pointer fields: a partial `limits:` or `rate_limit:`
// block must not zero the documented defaults of its sibling keys.
type rawConfig struct {
	Listen                  *string             `yaml:"listen"`
	AdminListen             *string             `yaml:"admin_listen"`
	AdminTokenHash          *string             `yaml:"admin_token_hash"`
	TokenHashes             *[]string           `yaml:"token_hashes"`
	BaseURL                 *string             `yaml:"base_url"`
	AllowedOrigins          *[]string           `yaml:"allowed_origins"`
	TrustedProxies          *[]string           `yaml:"trusted_proxies"`
	AllowNonLoopbackTargets *bool               `yaml:"allow_non_loopback_targets"`
	ACL                     *rawACLConfig       `yaml:"acl"`
	RateLimit               *rawRateLimitConfig `yaml:"rate_limit"`
	Limits                  *rawLimitsConfig    `yaml:"limits"`
	PingInterval            *string             `yaml:"ping_interval"`
	PongWait                *string             `yaml:"pong_wait"`
	StreamIdleTimeout       *string             `yaml:"stream_idle_timeout"`
	LogLevel                *string             `yaml:"log_level"`
}

type rawACLConfig struct {
	Whitelist *[]string `yaml:"whitelist"`
	Blacklist *[]string `yaml:"blacklist"`
}

type rawRateLimitConfig struct {
	GlobalPerIPRate  *float64 `yaml:"global_per_ip_rate"`
	GlobalPerIPBurst *int     `yaml:"global_per_ip_burst"`
	PerTunnelRate    *float64 `yaml:"per_tunnel_rate"`
	PerTunnelBurst   *int     `yaml:"per_tunnel_burst"`
}

type rawLimitsConfig struct {
	MaxRequestBodyBytes  *int64 `yaml:"max_request_body_bytes"`
	MaxResponseBodyBytes *int64 `yaml:"max_response_body_bytes"`
	MaxStreams           *int   `yaml:"max_streams"`
}

// UnmarshalYAML decodes a YAML document on top of the current defaults.
func (c *Config) UnmarshalYAML(node *yaml.Node) error {
	var raw rawConfig
	if err := node.Decode(&raw); err != nil {
		return err
	}
	if raw.Listen != nil {
		c.Listen = *raw.Listen
	}
	if raw.AdminListen != nil {
		c.AdminListen = *raw.AdminListen
	}
	if raw.AdminTokenHash != nil {
		c.AdminTokenHash = *raw.AdminTokenHash
	}
	if raw.TokenHashes != nil {
		c.TokenHashes = *raw.TokenHashes
	}
	if raw.BaseURL != nil {
		c.BaseURL = *raw.BaseURL
	}
	if raw.AllowedOrigins != nil {
		c.AllowedOrigins = *raw.AllowedOrigins
	}
	if raw.TrustedProxies != nil {
		c.TrustedProxies = *raw.TrustedProxies
	}
	if raw.AllowNonLoopbackTargets != nil {
		c.AllowNonLoopbackTargets = *raw.AllowNonLoopbackTargets
	}
	if raw.ACL != nil {
		if raw.ACL.Whitelist != nil {
			c.ACL.Whitelist = *raw.ACL.Whitelist
		}
		if raw.ACL.Blacklist != nil {
			c.ACL.Blacklist = *raw.ACL.Blacklist
		}
	}
	if raw.RateLimit != nil {
		if raw.RateLimit.GlobalPerIPRate != nil {
			c.RateLimit.GlobalPerIPRate = *raw.RateLimit.GlobalPerIPRate
		}
		if raw.RateLimit.GlobalPerIPBurst != nil {
			c.RateLimit.GlobalPerIPBurst = *raw.RateLimit.GlobalPerIPBurst
		}
		if raw.RateLimit.PerTunnelRate != nil {
			c.RateLimit.PerTunnelRate = *raw.RateLimit.PerTunnelRate
		}
		if raw.RateLimit.PerTunnelBurst != nil {
			c.RateLimit.PerTunnelBurst = *raw.RateLimit.PerTunnelBurst
		}
	}
	if raw.Limits != nil {
		if raw.Limits.MaxRequestBodyBytes != nil {
			c.Limits.MaxRequestBodyBytes = *raw.Limits.MaxRequestBodyBytes
		}
		if raw.Limits.MaxResponseBodyBytes != nil {
			c.Limits.MaxResponseBodyBytes = *raw.Limits.MaxResponseBodyBytes
		}
		if raw.Limits.MaxStreams != nil {
			c.Limits.MaxStreams = *raw.Limits.MaxStreams
		}
	}
	if raw.LogLevel != nil {
		c.LogLevel = *raw.LogLevel
	}
	var err error
	if c.PingInterval, err = duration(raw.PingInterval, c.PingInterval); err != nil {
		return fmt.Errorf("ping_interval: %w", err)
	}
	if c.PongWait, err = duration(raw.PongWait, c.PongWait); err != nil {
		return fmt.Errorf("pong_wait: %w", err)
	}
	if c.StreamIdleTimeout, err = duration(raw.StreamIdleTimeout, c.StreamIdleTimeout); err != nil {
		return fmt.Errorf("stream_idle_timeout: %w", err)
	}
	return nil
}

func duration(s *string, fallback time.Duration) (time.Duration, error) {
	if s == nil || *s == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(*s)
	if err != nil {
		return 0, err
	}
	return d, nil
}

// Load reads defaults, optionally overlays a YAML file, then applies env vars.
func Load(path string) (Config, error) {
	c := Default()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return c, fmt.Errorf("read config %q: %w", path, err)
		}
		if err := yaml.Unmarshal(data, &c); err != nil {
			return c, fmt.Errorf("parse config %q: %w", path, err)
		}
	}
	if err := applyEnv(&c); err != nil {
		return c, err
	}
	return c, nil
}

func applyEnv(c *Config) error {
	if v := os.Getenv("RAYLTUNNEL_LISTEN"); v != "" {
		c.Listen = v
	}
	if v := os.Getenv("RAYLTUNNEL_ADMIN_LISTEN"); v != "" {
		c.AdminListen = v
	}
	if v := os.Getenv("RAYLTUNNEL_ADMIN_TOKEN_HASH"); v != "" {
		c.AdminTokenHash = v
	}
	if v := os.Getenv("RAYLTUNNEL_TOKEN_HASHES"); v != "" {
		parts := strings.Split(v, ",")
		c.TokenHashes = c.TokenHashes[:0]
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				c.TokenHashes = append(c.TokenHashes, p)
			}
		}
	}
	if v := os.Getenv("RAYLTUNNEL_BASE_URL"); v != "" {
		c.BaseURL = v
	}
	if v := os.Getenv("RAYLTUNNEL_ALLOW_NON_LOOPBACK"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("RAYLTUNNEL_ALLOW_NON_LOOPBACK: %w", err)
		}
		c.AllowNonLoopbackTargets = b
	}
	return nil
}

// Validate rejects insecure or nonsensical configurations.
func (c Config) Validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen must not be empty")
	}
	if c.AdminListen == "" {
		return fmt.Errorf("admin_listen must not be empty")
	}
	host, _, err := net.SplitHostPort(c.AdminListen)
	if err != nil {
		return fmt.Errorf("admin_listen must be host:port: %w", err)
	}
	if !isLoopbackHost(host) {
		// An empty host (":9090") binds every interface and would publicly
		// expose the admin API; it is not an implicit loopback address.
		return fmt.Errorf("admin_listen must bind to a loopback address (127.0.0.0/8, ::1 or localhost), got %q", host)
	}
	if len(c.TokenHashes) == 0 {
		return fmt.Errorf("at least one token hash is required")
	}
	for _, h := range c.TokenHashes {
		if err := validateHash(h); err != nil {
			return fmt.Errorf("token hash: %w", err)
		}
	}
	if err := validateHash(c.AdminTokenHash); err != nil {
		return fmt.Errorf("admin token hash: %w", err)
	}
	for _, group := range [][]string{c.ACL.Whitelist, c.ACL.Blacklist, c.TrustedProxies} {
		for _, s := range group {
			if _, _, err := net.ParseCIDR(s); err != nil {
				return fmt.Errorf("invalid CIDR %q: %w", s, err)
			}
		}
	}
	if c.RateLimit.GlobalPerIPRate <= 0 || c.RateLimit.GlobalPerIPBurst <= 0 ||
		c.RateLimit.PerTunnelRate <= 0 || c.RateLimit.PerTunnelBurst <= 0 {
		return fmt.Errorf("rate limits and bursts must be positive")
	}
	if c.PingInterval <= 0 || c.PongWait <= 0 || c.StreamIdleTimeout <= 0 {
		return fmt.Errorf("durations must be positive")
	}
	if c.Limits.MaxStreams < 1 {
		return fmt.Errorf("max_streams must be at least 1")
	}
	if c.Limits.MaxRequestBodyBytes <= 0 || c.Limits.MaxResponseBodyBytes <= 0 {
		return fmt.Errorf("body limits must be positive")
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

func validateHash(s string) error {
	parts := strings.Split(s, ":")
	if len(parts) != 3 || parts[0] != "sha256" {
		return fmt.Errorf("malformed hash %q", redact(s))
	}
	salt, err := hex.DecodeString(parts[1])
	if err != nil || len(salt) != 16 {
		return fmt.Errorf("malformed hash salt")
	}
	sum, err := hex.DecodeString(parts[2])
	if err != nil || len(sum) != 32 {
		return fmt.Errorf("malformed hash digest")
	}
	return nil
}

// redact never returns raw token material, only the algorithm prefix.
func redact(s string) string {
	if i := strings.IndexByte(s, ':'); i >= 0 {
		return s[:i]
	}
	return "<redacted>"
}
