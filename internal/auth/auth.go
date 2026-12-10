// Package auth implements salted SHA-256 bearer token verification.
// Raw tokens are never logged or returned; only a short digest label is.
package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
)

const bearerPrefix = "Bearer "

type entry struct {
	saltHex string
	digest  string
	label   string
}

// Store verifies bearer tokens against a set of salted hashes.
type Store struct {
	entries []entry
}

// HashToken returns sha256:<salt hex>:<sha256(salt||token) hex>.
func HashToken(token string, salt []byte) string {
	return "sha256:" + hex.EncodeToString(salt) + ":" + digest(salt, token)
}

func digest(salt []byte, token string) string {
	h := sha256.New()
	h.Write(salt)
	h.Write([]byte(token))
	return hex.EncodeToString(h.Sum(nil))
}

// NewStore parses and validates hash entries.
func NewStore(hashes []string) (*Store, error) {
	s := &Store{}
	for _, h := range hashes {
		parts := strings.Split(h, ":")
		if len(parts) != 3 || parts[0] != "sha256" {
			return nil, fmt.Errorf("malformed token hash")
		}
		salt, err := hex.DecodeString(parts[1])
		if err != nil || len(salt) != 16 {
			return nil, fmt.Errorf("malformed token hash salt")
		}
		sum, err := hex.DecodeString(parts[2])
		if err != nil || len(sum) != 32 {
			return nil, fmt.Errorf("malformed token hash digest")
		}
		s.entries = append(s.entries, entry{
			saltHex: parts[1],
			digest:  parts[2],
			label:   Label(h),
		})
	}
	return s, nil
}

// Label returns the safe, loggable label for a hash: the first 8 digest chars.
func Label(hash string) string {
	parts := strings.Split(hash, ":")
	if len(parts) != 3 || len(parts[2]) < 8 {
		return "????????"
	}
	return parts[2][:8]
}

// VerifyBearer returns whether the Authorization header matches a known token,
// along with a short label suitable for logs.
func (s *Store) VerifyBearer(header string) (bool, string) {
	if s == nil || !strings.HasPrefix(header, bearerPrefix) {
		return false, ""
	}
	token := strings.TrimPrefix(header, bearerPrefix)
	if token == "" {
		return false, ""
	}
	for _, e := range s.entries {
		salt, err := hex.DecodeString(e.saltHex)
		if err != nil {
			continue
		}
		got := digest(salt, token)
		if subtle.ConstantTimeCompare([]byte(got), []byte(e.digest)) == 1 {
			return true, e.label
		}
	}
	return false, ""
}

// ExtractBearer returns the token from an Authorization header, or "".
func ExtractBearer(r *http.Request) string {
	if r == nil {
		return ""
	}
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, bearerPrefix) {
		return ""
	}
	return strings.TrimPrefix(h, bearerPrefix)
}
