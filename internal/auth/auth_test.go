package auth

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVerifyBearer(t *testing.T) {
	salt := []byte("0123456789abcdef")
	h := HashToken("secret-token", salt)
	if !strings.HasPrefix(h, "sha256:30313233343536373839616263646566:") {
		t.Fatalf("unexpected hash format: %q", h)
	}
	s, err := NewStore([]string{h})
	if err != nil {
		t.Fatal(err)
	}
	if ok, label := s.VerifyBearer("Bearer secret-token"); !ok {
		t.Fatal("harus diterima")
	} else if strings.Contains(label, "secret-token") || len(label) != 8 {
		t.Fatalf("label tidak aman: %q", label)
	}
	if ok, _ := s.VerifyBearer("Bearer wrong"); ok {
		t.Fatal("harus ditolak")
	}
	if ok, _ := s.VerifyBearer(""); ok {
		t.Fatal("header kosong harus ditolak")
	}
	if ok, _ := s.VerifyBearer("bearer secret-token"); ok {
		t.Fatal("prefix harus case-sensitive")
	}
}

func TestNewStoreRejectsMalformedHash(t *testing.T) {
	for _, h := range []string{"plaintext", "sha256:aa:bb", "sha256:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz:bb"} {
		if _, err := NewStore([]string{h}); err == nil {
			t.Errorf("%q harus error", h)
		}
	}
}

func TestExtractBearer(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Authorization", "Bearer abc")
	if got := ExtractBearer(r); got != "abc" {
		t.Fatalf("got %q", got)
	}
	r.Header.Set("Authorization", "Basic abc")
	if got := ExtractBearer(r); got != "" {
		t.Fatalf("got %q", got)
	}
}

func TestEmptyStoreDeniesAll(t *testing.T) {
	s, err := NewStore(nil)
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.VerifyBearer("Bearer anything"); ok {
		t.Fatal("store kosong harus menolak")
	}
}
