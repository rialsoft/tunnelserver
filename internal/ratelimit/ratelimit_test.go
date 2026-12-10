package ratelimit

import (
	"testing"
	"time"

	"github.com/rialsoft/tunnelserver/internal/config"
)

func TestBurstThenRejectAndRefill(t *testing.T) {
	r := NewRegistry(config.RateLimitConfig{
		GlobalPerIPRate: 1, GlobalPerIPBurst: 2,
		PerTunnelRate: 100, PerTunnelBurst: 100,
	})
	defer r.Stop()
	if ok, _ := r.Allow("1.2.3.4", "s1", "/a"); !ok {
		t.Fatal("pertama harus izin")
	}
	if ok, _ := r.Allow("1.2.3.4", "s1", "/a"); !ok {
		t.Fatal("kedua harus izin")
	}
	if ok, d := r.Allow("1.2.3.4", "s1", "/a"); ok || d <= 0 {
		t.Fatalf("ketiga harus 429, got %v %v", ok, d)
	}
}

func TestKeysAreIndependent(t *testing.T) {
	cfg := config.RateLimitConfig{
		GlobalPerIPRate: 100, GlobalPerIPBurst: 3,
		PerTunnelRate: 100, PerTunnelBurst: 1,
	}
	r := NewRegistry(cfg)
	defer r.Stop()
	if ok, _ := r.Allow("1.1.1.1", "s1", "/a"); !ok {
		t.Fatal("pertama harus izin")
	}
	if ok, _ := r.Allow("1.1.1.1", "s1", "/a"); ok {
		t.Fatal("bucket yang sama harus penuh")
	}
	if ok, _ := r.Allow("2.2.2.2", "s2", "/a"); !ok {
		t.Fatal("IP lain harus punya bucket sendiri")
	}
	if ok, _ := r.Allow("1.1.1.1", "s3", "/a"); !ok {
		t.Fatal("sesi lain harus punya bucket sendiri")
	}
}

func TestRefill(t *testing.T) {
	r := NewRegistry(config.RateLimitConfig{
		GlobalPerIPRate: 100, GlobalPerIPBurst: 1,
		PerTunnelRate: 100, PerTunnelBurst: 1,
	})
	defer r.Stop()
	if ok, _ := r.Allow("9.9.9.9", "s1", "/a"); !ok {
		t.Fatal("pertama harus izin")
	}
	if ok, _ := r.Allow("9.9.9.9", "s1", "/a"); ok {
		t.Fatal("harus penuh")
	}
	time.Sleep(25 * time.Millisecond)
	if ok, _ := r.Allow("9.9.9.9", "s1", "/a"); !ok {
		t.Fatal("bucket harus terisi kembali")
	}
}

func TestNonPositiveRateIsUnlimited(t *testing.T) {
	r := NewRegistry(config.RateLimitConfig{})
	defer r.Stop()
	for i := 0; i < 10; i++ {
		if ok, _ := r.Allow("5.5.5.5", "s", "/"); !ok {
			t.Fatal("rate <= 0 harus unlimited")
		}
	}
}
