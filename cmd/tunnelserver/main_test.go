package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/rialsoft/tunnelserver/internal/auth"
	"github.com/rialsoft/tunnelserver/internal/config"
	"github.com/rialsoft/tunnelserver/internal/metrics"
	"github.com/rialsoft/tunnelserver/internal/server"
	"github.com/rialsoft/tunnelserver/internal/tunnel"
)

const testHash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func TestBuildAndConfigSmoke(t *testing.T) {
	t.Setenv("AITUNNEL_TOKEN_HASHES", testHash)
	t.Setenv("AITUNNEL_ADMIN_TOKEN_HASH", testHash)

	c, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}

	store, err := auth.NewStore([]string{testHash})
	if err != nil {
		t.Fatal(err)
	}
	_ = server.NewHandler(tunnel.NewRegistry(true), metrics.New(), store, store, time.Now())

	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(cwd, "..", "..")
	bin := filepath.Join(t.TempDir(), "tunnelserver")
	cmd := exec.Command("go", "build", "-ldflags", "-X main.version=smoke", "-o", bin, "./cmd/tunnelserver")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}
	if info, err := os.Stat(bin); err != nil || info.Size() == 0 {
		t.Fatalf("binary missing or empty: %v", err)
	}
}
