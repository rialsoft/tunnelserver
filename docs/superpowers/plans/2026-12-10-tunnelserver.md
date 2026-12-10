# AITunnel Server Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Repository:** `https://github.com/rialsoft/tunnelserver.git` (branch `main`, masih kosong — seluruh kode dibuat dari awal oleh rencana ini). Sebelum commit pertama: `git init -b main && git remote add origin https://github.com/rialsoft/tunnelserver.git`.

**Goal:** Membangun server Go di `tunnelserver/` yang menerima koneksi WebSocket terautentikasi dari client, memetakan path publik ke port lokal via multiplexing, dan memproxy HTTP/SSE dengan ACL, rate limiting, monitoring, dan pembatasan keamanan.

**Architecture:** Server berupa satu proses Go yang menyajikan (1) listener publik untuk traffic tunnel + status endpoint milik client, dan (2) listener admin terpisah di loopback untuk manajemen + Prometheus. Satu koneksi WebSocket per sesi client; setiap request publik diberi ID uint64 dan dikirim sebagai frame kontrol JSON + frame binary berisi potongan body, lalu client mengembalikan `response_start` + potongan response. Tidak ada state di disk; seluruh sesi hidup di memory registry. TLS ditangani reverse proxy di luar proses Go.

**Tech Stack:** Go 1.23+, `github.com/gorilla/websocket` (diverifikasi via Context7), `gopkg.in/yaml.v3` (Context7: `/yaml/go-yaml`), `github.com/prometheus/client_golang` (Context7: `/prometheus/client_golang`), stdlib (`crypto/rand`, `crypto/subtle`, `net/http`, `log/slog`, `testing`). Tidak ada dependency pihak ketiga lain.

**Spec:** Rencana client (repo `tunnelclient`): `docs/superpowers/plans/2026-12-10-tunnelclient.md`. Arsitektur inspirasi: DeepWiki `localtunnel/server` + `localtunnel/localtunnel` (server assignment, subdomain/path routing, socket pooling), diadaptasi ke protokol WebSocket multiplexed ala ngrok.

## Global Constraints

- Modul Go: `module github.com/rialsoft/tunnelserver`, `go 1.23`. Letak semua file relatif terhadap `tunnelserver/`.
- Nama repo menentukan direktori, module path, dan nama binary (`tunnelserver` / `tunnelclient`). Branding wire, metrik, dan env tetap `aitunnel` / `AITUNNEL_*` sesuai nama proyek.
- Kontrak protokol: `protocol.Version = 1`, `protocol.Subprotocol = "aitunnel.1"`, `protocol.ControlPath = "/_aitunnel/connect"`. File `internal/protocol/protocol.go` **harus identik byte-for-byte** dengan versi client. Perubahan versi/kontrak wajib diubah di kedua repo dalam commit yang sama.
- Batas frame: `MaxControlFrameBytes = 1 << 20` (1 MiB), `MaxChunkBytes = 256 << 10` (256 KiB), `IDBytes = 8` (uint64 big-endian di awal frame binary). Frame binary dengan payload kosong = EOF untuk ID tersebut.
- Default limit: `max_request_body_bytes = 33554432` (32 MiB), `max_response_body_bytes = 67108864` (64 MiB), `max_streams_per_session = 32`, `ping_interval = 30s`, `pong_wait = 60s`, `stream_idle_timeout = 120s`.
- Token disimpan hanya sebagai `sha256:<saltHex>:<hashHex>`; verifikasi memakai `crypto/subtle.ConstantTimeCompare`. Token mentah **dilarang** muncul di log atau respons error.
- Semua `target` rute harus loopback (`127.0.0.0/8`, `::1`, `localhost`) kecuali `allow_non_loopback_targets: true`. Default `false` (pencegahan SSRF).
- TLS bukan tanggung jawab proses Go: server hanya.listen HTTP biasa. `X-Forwarded-For` dipercaya **hanya** dari CIDR di `trusted_proxies`; jika kosong, pakai `RemoteAddr`.
- Admin listener default `127.0.0.1:9090`, wajib Bearer token admin terpisah; tidak boleh diekspos publik.
- Setiap task diakhiri commit dengan pesan `feat:`/`test:`/`refactor:` sesuai perubahan.

## Shared Wire Contract (v1) — identik di server & client

Handshake: client `GET /_aitunnel/connect`, header `Authorization: Bearer <token>`, `Sec-WebSocket-Protocol: aitunnel.1`.

Tipe frame teks (JSON, field `v` wajib `1`):

| Type | Arah | Field wajib | Field opsional |
|---|---|---|---|
| `register` | C→S | `routes` | - |
| `registered` | S→C | `session_id`, `routes`, `base_url` | - |
| `request` | S→C | `id`, `method`, `path`, `headers`, `has_body` | `raw_query` |
| `response_start` | C→S | `id`, `status`, `headers` | - |
| `stream_error` | C→S | `id`, `message` | - |
| `error` | dua arah | `code`, `message` | `id` |
| `close` | dua arah | - | `message` |

Struktur Go (didefinisikan identik di kedua repo):

```go
type RouteSpec struct {
    Prefix      string `json:"prefix"`
    Target      string `json:"target"`
    StripPrefix bool   `json:"strip_prefix"`
}

type Message struct {
    V         int         `json:"v"`
    Type      string      `json:"type"`
    ID        uint64      `json:"id,omitempty"`
    Method    string      `json:"method,omitempty"`
    Path      string      `json:"path,omitempty"`
    RawQuery  string      `json:"raw_query,omitempty"`
    Headers   http.Header `json:"headers,omitempty"`
    HasBody   bool        `json:"has_body,omitempty"`
    Status    int         `json:"status,omitempty"`
    SessionID string      `json:"session_id,omitempty"`
    Routes    []RouteSpec `json:"routes,omitempty"`
    BaseURL   string      `json:"base_url,omitempty"`
    Code      string      `json:"code,omitempty"`
    Message   string      `json:"message,omitempty"`
}
```

Alur body: setelah frame `request`/`response_start` dengan `has_body: true`, dikirim satu atau lebih frame binary `[8-byte big-endian id][chunk]`; frame dengan chunk kosong menandai EOF. Chunk dari ID berbeda boleh berseling.

Aturan header: buang hop-by-hop (`Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`); `Host` ditulis ulang ke host target; `X-Forwarded-For` dari publik ditimpa dengan IP publik (bukan diteruskan mentah); tambah `X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Aitunnel-Session`.

Pemetaan error publik: tidak ada rute → 404; ACL deny → 403; rate limit → 429 + `Retry-After`; sesi tidak online → 502; client `stream_error` sebelum header → 502; timeout/idle → 504.

## Review Focus

Berikut input/failure mode yang paling mungkin merusak perilaku dan belum secara eksplisit diuji oleh task utama. Test sudah ditambahkan ke task yang memiliki kode terkait.

1. **Response SSE tanpa Content-Length dengan jeda lama** — harus dialirkan per potongan, tidak di-buffer sampai selesai, dan tidak terkena write timeout global. → test di Task 7 (`TestSSEStreamIsFlushedPerChunk`) dan Task 8 (`TestProxyStreamsSSEWithoutBuffering`).
2. **Chunk body berseling antar-ID + EOF** — demux harus mengembalikan potongan ke stream yang benar. → test di Task 1 (`TestInterleavedChunkDecode`) dan Task 7 (`TestConcurrentStreamsInterleaved`).
3. **Prefix rute tumpang tindih & trailing slash** — `/api/v1` harus menang atas `/api`; `/apiary` tidak boleh cocok dengan `/api`. → test di Task 6 (`TestLongestPrefixMatch`) dan Task 8 (`TestIngressRouteMatching`).
4. **Blacklist menang atas whitelist + CIDR IPv6** — IP yang masuk dua-duanya harus ditolak; `2001:db8::/32` harus terdeteksi. → test di Task 4 (`TestBlacklistPrecedenceAndIPv6`).
5. **Target non-loopback ditolak (SSRF) & header hop-by-hop dibuang** — rute ke `http://192.168.1.1` harus error saat register; `Connection`/`X-Forwarded-For` tidak boleh sampai ke client. → test di Task 6 (`TestValidateRoutesRejectsNonLoopback`) dan Task 8 (`TestHopByHopHeadersStripped`).

---

### Task 1: Protokol kawat v1 (`internal/protocol`)

**Files:**
- Create: `tunnelserver/internal/protocol/protocol.go`
- Test: `tunnelserver/internal/protocol/protocol_test.go`

**Interfaces:**
- Consumes: `github.com/gorilla/websocket`, `net/http`.
- Produces: `protocol.Version`, `protocol.Subprotocol`, `protocol.ControlPath`, `protocol.MaxControlFrameBytes`, `protocol.MaxChunkBytes`, `protocol.IDBytes`, konstanta `TypeRegister`/`TypeRegistered`/`TypeRequest`/`TypeResponseStart`/`TypeStreamError`/`TypeError`/`TypeClose`; tipe `Message`, `RouteSpec`; fungsi `WriteControl(ws *websocket.Conn, m Message) error`, `ReadControl(ws *websocket.Conn) (Message, error)`, `DecodeControl(b []byte) (Message, error)`, `EncodeChunk(id uint64, payload []byte) []byte`, `DecodeChunk(b []byte) (uint64, []byte, error)`, `StripPath(path, prefix string) string`.

- [ ] **Step 1: Tulis test gagal untuk round-trip kontrol, chunk, kasus khusus**

```go
func TestControlRoundTrip(t *testing.T) {
    m := Message{V: Version, Type: TypeRequest, ID: 42, Method: "POST",
        Path: "/ollama/v1/chat", RawQuery: "stream=true", HasBody: true,
        Headers: http.Header{"Content-Type": []string{"application/json"}}}
    b, err := json.Marshal(m)
    if err != nil { t.Fatal(err) }
    var got Message
    if err := json.Unmarshal(b, &got); err != nil { t.Fatal(err) }
    if got.Type != TypeRequest || got.ID != 42 || got.Path != "/ollama/v1/chat" || got.RawQuery != "stream=true" || !got.HasBody { t.Fatalf("got %+v", got) }
    if got.Headers.Get("Content-Type") != "application/json" { t.Fatalf("header hilang: %+v", got.Headers) }
}

func TestStripPath(t *testing.T) {
    if got := StripPath("/ollama/api/tags", "/ollama"); got != "/api/tags" { t.Fatalf("got %q", got) }
    if got := StripPath("/ollamaX/tags", "/ollama"); got != "/ollamaX/tags" { t.Fatalf("got %q", got) }
}

func TestEncodeDecodeChunk(t *testing.T) {
    frame := EncodeChunk(0x0102030405060708, []byte("hello"))
    if len(frame) != IDBytes+5 { t.Fatalf("panjang = %d", len(frame)) }
    id, payload, err := DecodeChunk(frame)
    if err != nil || id != 0x0102030405060708 || string(payload) != "hello" { t.Fatalf("got %d %q %v", id, payload, err) }
}

func TestInterleavedChunkDecode(t *testing.T) {
    for _, id := range []uint64{1, 2, 1, 2} {
        id, _, err := DecodeChunk(EncodeChunk(id, []byte{byte(id)}))
        if err != nil { t.Fatal(err) }
    }
}

func TestDecodeChunkRejectsShortAndOversized(t *testing.T) {
    if _, _, err := DecodeChunk([]byte{1, 2, 3}); err == nil { t.Fatal("harus error") }
    big := EncodeChunk(1, make([]byte, MaxChunkBytes+1))
    if _, _, err := DecodeChunk(big); err == nil { t.Fatal("harus error") }
}

func TestReadControlEnforcesVersionAndSize(t *testing.T) {
    // pakai websocket test server yang mengirim JSON v=2 dan frame > 1 MiB; keduanya harus error
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/protocol -v`
Expected: FAIL — `undefined: protocol.Version` / `undefined: EncodeChunk`.

- [ ] **Step 3: Implementasi `internal/protocol/protocol.go`**

Deklarasikan konstanta, struct, `Type*` sesuai tabel kontrak. `WriteControl` memakai `json.Marshal` + `ws.WriteMessage(websocket.TextMessage, b)`. `DecodeControl(b)` melakukan unmarshal + validasi `v`/`type`/ukuran; `ReadControl` tinggal memanggil `ws.ReadMessage()`, menolak tipe bukan `TextMessage`, lalu meneruskan byte ke `DecodeControl`. `EncodeChunk` mengalokasikan `IDBytes+len(payload)` dan menulis ID big-endian; `DecodeChunk` menolak `len(b) < IDBytes` dan `len(b)-IDBytes > MaxChunkBytes`. `StripPath(path, prefix)` mengembalikan path tanpa prefix hanya jika `path == prefix` atau karakter setelah prefix adalah `/`; selain itu path dikembalikan apa adanya.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/protocol -v`
Expected: PASS (5 test).

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/protocol/
git commit -m "feat: define aitunnel wire protocol v1"
```

---

### Task 2: Konfigurasi & validasi (`internal/config`)

**Files:**
- Create: `tunnelserver/internal/config/config.go`
- Test: `tunnelserver/internal/config/config_test.go`
- Create: `tunnelserver/config.example.yaml`

**Interfaces:**
- Consumes: `gopkg.in/yaml.v3` (`yaml.Unmarshal`), stdlib `os`, `net`.
- Produces: `config.Config`, `config.ACLConfig`, `config.RateLimitConfig`, `config.LimitsConfig`; `config.Default() Config`; `config.Load(path string) (Config, error)`; `(*Config).Validate() error`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestLoadDefaults(t *testing.T) {
    c, err := Load("")
    if err != nil { t.Fatal(err) }
    if c.Listen != ":8080" || c.AdminListen != "127.0.0.1:9090" { t.Fatalf("%+v", c) }
    if c.Limits.MaxStreams != 32 || c.PingInterval != 30*time.Second { t.Fatalf("%+v", c.Limits) }
}
func TestEnvOverridesYAML(t *testing.T) {
    // tulis file YAML sementara dengan listen: ":9000", set AITUNNEL_LISTEN=":9100"
    c, err := Load(path)
    if err != nil || c.Listen != ":9100" { t.Fatalf("got %q %v", c.Listen, err) }
}
func TestValidateRejectsBadValues(t *testing.T) {
    tests := []struct{ name string; mutate func(*Config) }{
        {"empty token hash", func(c *Config){ c.TokenHashes = nil }},
        {"bad CIDR", func(c *Config){ c.ACL.Blacklist = []string{"not-a-cidr"} }},
        {"zero burst", func(c *Config){ c.RateLimit.PerTunnelBurst = 0 }},
    }
    for _, tc := range tests { /* c := Default(); tc.mutate(&c); if c.Validate() == nil { t.Error(...) } } }
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/config -v`
Expected: FAIL — `undefined: Load`.

- [ ] **Step 3: Implementasi config**

`Config` berisi: `Listen`, `AdminListen`, `AdminTokenHash string`, `TokenHashes []string`, `BaseURL string`, `AllowedOrigins []string`, `TrustedProxies []string`, `AllowNonLoopbackTargets bool`, `ACL ACLConfig` (`Whitelist`, `Blacklist []string`), `RateLimit RateLimitConfig` (`GlobalPerIPRate float64`, `GlobalPerIPBurst int`, `PerTunnelRate float64`, `PerTunnelBurst int`), `Limits LimitsConfig` (`MaxRequestBodyBytes`, `MaxResponseBodyBytes int64`, `MaxStreams int`), `PingInterval`, `PongWait`, `StreamIdleTimeout time.Duration`, `LogLevel string`. `Default()` mengisi nilai dari Global Constraints. `Load(path)` mulai dari `Default()`, jika path tidak kosong baca file lalu `yaml.Unmarshal`, lalu terapkan env: `AITUNNEL_LISTEN`, `AITUNNEL_ADMIN_LISTEN`, `AITUNNEL_ADMIN_TOKEN_HASH`, `AITUNNEL_TOKEN_HASHES` (koma), `AITUNNEL_BASE_URL`, `AITUNNEL_ALLOW_NON_LOOPBACK`. `Validate()` menolak token hash kosong/format salah, CIDR invalid, rate/burst ≤ 0, durasi ≤ 0, `MaxStreams < 1`. Tulis `config.example.yaml` dengan contoh lengkap yang valid.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/config -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/config tunnelserver/config.example.yaml
git commit -m "feat: add validated YAML/env configuration"
```

---

### Task 3: Autentikasi token (`internal/auth`)

**Files:**
- Create: `tunnelserver/internal/auth/auth.go`
- Test: `tunnelserver/internal/auth/auth_test.go`

**Interfaces:**
- Consumes: `config.Config`.
- Produces: `auth.Store`; `auth.NewStore(hashes []string) (*Store, error)`; `(*Store).VerifyBearer(header string) (ok bool, label string)`; `auth.ExtractBearer(r *http.Request) string`; `auth.HashToken(token string, salt []byte) string` (dipakai CLI admin pembuat hash di test).

- [ ] **Step 1: Tulis test gagal**

```go
func TestVerifyBearer(t *testing.T) {
    salt := []byte("0123456789abcdef")
    h := HashToken("secret-token", salt)
    s, err := NewStore([]string{h})
    if err != nil { t.Fatal(err) }
    if ok, _ := s.VerifyBearer("Bearer secret-token"); !ok { t.Fatal("harus diterima") }
    if ok, _ := s.VerifyBearer("Bearer wrong"); ok { t.Fatal("harus ditolak") }
    if ok, _ := s.VerifyBearer(""); ok { t.Fatal("header kosong harus ditolak") }
}
func TestNewStoreRejectsMalformedHash(t *testing.T) {
    if _, err := NewStore([]string{"plaintext"}); err == nil { t.Fatal("harus error") }
}
func TestExtractBearer(t *testing.T) {
    r := httptest.NewRequest("GET", "/", nil)
    r.Header.Set("Authorization", "Bearer abc")
    if ExtractBearer(r) != "abc" { t.Fatal("gagal ekstrak") }
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/auth -v`
Expected: FAIL — `undefined: NewStore`.

- [ ] **Step 3: Implementasi auth**

`HashToken` = `"sha256:" + hex(salt) + ":" + hex(sha256(salt || token))`. `NewStore` mem-parsing tiap hash (3 bagian dipisah `:`); salt harus 16 byte hex, hash 32 byte hex, jika tidak error. `VerifyBearer` memotong prefix `"Bearer "` case-sensitive, meng-hash token dengan salt tiap entri, membandingkan dengan `subtle.ConstantTimeCompare`, mengembalikan `label` = 8 karakter pertama hash (aman untuk log). `ExtractBearer` mengembalikan string setelah prefix atau `""`.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/auth -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/auth
git commit -m "feat: add constant-time bearer token auth"
```

---

### Task 4: ACL IP whitelist/blacklist (`internal/acl`)

**Files:**
- Create: `tunnelserver/internal/acl/acl.go`
- Test: `tunnelserver/internal/acl/acl_test.go`

**Interfaces:**
- Consumes: `config.Config`, `net`, `net/http`.
- Produces: `acl.Matcher`; `acl.NewMatcher(whitelist, blacklist []string) (*Matcher, error)`; `(*acl.Matcher).Allowed(ip net.IP) bool`; `acl.PublicIP(r *http.Request, trusted []*net.IPNet) net.IP`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestBlacklistPrecedenceAndIPv6(t *testing.T) {
    m, _ := NewMatcher([]string{"10.0.0.0/8", "2001:db8::/32"}, []string{"10.1.2.3/32"})
    if !m.Allowed(net.ParseIP("10.0.5.5")) { t.Fatal("whitelist harus mengizinkan") }
    if m.Allowed(net.ParseIP("10.1.2.3")) { t.Fatal("blacklist harus menang") }
    if !m.Allowed(net.ParseIP("2001:db8::1")) { t.Fatal("IPv6 harus cocok") }
    if m.Allowed(net.ParseIP("192.168.1.1")) { t.Fatal("di luar whitelist harus ditolak") }
}
func TestEmptyWhitelistAllowsAllExceptBlacklist(t *testing.T) {
    m, _ := NewMatcher(nil, []string{"203.0.113.0/24"})
    if !m.Allowed(net.ParseIP("8.8.8.8")) { t.Fatal("harus izin") }
    if m.Allowed(net.ParseIP("203.0.113.9")) { t.Fatal("harus tolak") }
}
func TestPublicIPTrustsProxyOnlyFromTrustedCIDR(t *testing.T) {
    r := httptest.NewRequest("GET", "/", nil)
    r.RemoteAddr = "198.51.100.10:1234"
    r.Header.Set("X-Forwarded-For", "10.1.2.3")
    trusted := []*net.IPNet{{IP: net.ParseIP("198.51.100.0"), Mask: net.CIDRMask(24, 32)}}
    if got := PublicIP(r, trusted); !got.Equal(net.ParseIP("10.1.2.3")) { t.Fatalf("got %v", got) }
    if got := PublicIP(r, nil); !got.Equal(net.ParseIP("198.51.100.10")) { t.Fatalf("got %v", got) }
}
func TestNewMatcherRejectsBadCIDR(t *testing.T) {
    if _, err := NewMatcher([]string{"bad"}, nil); err == nil { t.Fatal("harus error") }
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/acl -v`
Expected: FAIL — `undefined: NewMatcher`.

- [ ] **Step 3: Implementasi ACL**

`NewMatcher` parse tiap string dengan `net.ParseCIDR`, simpan `*net.IPNet`. `Allowed`: jika IP cocok blacklist → `false`; jika whitelist kosong → `true`; jika cocok whitelist → `true`; else `false`. `PublicIP`: parse `RemoteAddr` via `net.SplitHostPort`; jika ada trusted CIDR yang mengandung remote dan header `X-Forwarded-For` tidak kosong, pakai entri pertama (trim spasi); jika tidak, remote IP. Kembalikan `nil` jika parsing gagal.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/acl -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/acl
git commit -m "feat: add IP allow/deny matcher"
```

---

### Task 5: Rate limiter (`internal/ratelimit`)

**Files:**
- Create: `tunnelserver/internal/ratelimit/ratelimit.go`
- Test: `tunnelserver/internal/ratelimit/ratelimit_test.go`

**Interfaces:**
- Consumes: `config.RateLimitConfig`, `time`, `sync`.
- Produces: `ratelimit.Registry`; `ratelimit.NewRegistry(cfg config.RateLimitConfig) *Registry`; `(*Registry).Allow(publicIP, sessionID, routePrefix string) (allowed bool, retryAfter time.Duration)`; `(*Registry).Stop()`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestBurstThenRejectAndRefill(t *testing.T) {
    r := NewRegistry(config.RateLimitConfig{GlobalPerIPRate: 1, GlobalPerIPBurst: 2, PerTunnelRate: 100, PerTunnelBurst: 100})
    if ok, _ := r.Allow("1.2.3.4", "s1", "/a"); !ok { t.Fatal("pertama harus izin") }
    if ok, _ := r.Allow("1.2.3.4", "s1", "/a"); !ok { t.Fatal("kedua harus izin") }
    if ok, d := r.Allow("1.2.3.4", "s1", "/a"); ok || d <= 0 { t.Fatalf("ketiga harus 429, got %v %v", ok, d) }
}
func TestKeysAreIndependent(t *testing.T) {
    r := NewRegistry(/* burst 1 */)
    r.Allow("1.1.1.1", "s1", "/a")
    if ok, _ := r.Allow("2.2.2.2", "s1", "/a"); !ok { t.Fatal("IP lain harus punya bucket sendiri") }
    if ok, _ := r.Allow("1.1.1.1", "s2", "/a"); !ok { t.Fatal("sesi lain harus punya bucket sendiri") }
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/ratelimit -v`
Expected: FAIL — `undefined: NewRegistry`.

- [ ] **Step 3: Implementasi rate limiter**

Token bucket in-house (tanpa dependency): `type bucket struct { tokens float64; last time.Time; rate float64; burst float64 }` dengan `allow(now)`. `Registry` memegang `sync.Mutex`, `map[string]*bucket` untuk global per-IP dan `map[string]*bucket` untuk per-(session, route prefix), plus `time.Ticker` di `Stop()` untuk menghapus bucket idle > 10 menit. `Allow` mengecek global dulu lalu per-tunnel; jika gagal kembalikan `retryAfter` = `ceil((1-tokens)/rate)` sebagai `time.Duration`. Jika rate/burst ≤ 0, bucket dianggap unlimited (mengizinkan) agar konfigurasi tidak mematikan server.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/ratelimit -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/ratelimit
git commit -m "feat: add keyed token-bucket rate limiter"
```

---

### Task 6: Registry sesi & validasi rute (`internal/tunnel/registry.go`)

**Files:**
- Create: `tunnelserver/internal/tunnel/registry.go`
- Test: `tunnelserver/internal/tunnel/registry_test.go`

**Interfaces:**
- Consumes: `protocol.RouteSpec`, `protocol.Message`, `github.com/gorilla/websocket`.
- Produces: `tunnel.Session` (struct untuk Task 7), `tunnel.NewSession(id, tokenLabel string, routes []protocol.RouteSpec, ws *websocket.Conn) *Session`; `tunnel.Registry`; `tunnel.NewRegistry(loopbackOnly bool) *Registry`; `(*Registry).Add(*Session) error`, `Get(id string) (*Session, bool)`, `Remove(id string)`, `Count() int`, `Match(path string) (*Session, protocol.RouteSpec, bool)`; `tunnel.ValidateRoutes(routes []protocol.RouteSpec, loopbackOnly bool) error`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestValidateRoutesRejectsNonLoopback(t *testing.T) {
    err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/x", Target: "http://192.168.1.1:80"}}, true)
    if err == nil { t.Fatal("harus ditolak") }
    if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: "/x", Target: "http://127.0.0.1:11434"}}, true); err != nil { t.Fatal(err) }
}
func TestValidateRoutesRejectsBadPrefix(t *testing.T) {
    for _, p := range []string{"ollama", "/a/../b", "/a?x=1", "/a#b"} {
        if err := ValidateRoutes([]protocol.RouteSpec{{Prefix: p, Target: "http://127.0.0.1:1"}}, true); err == nil { t.Errorf("%q harus ditolak", p) }
    }
}
func TestLongestPrefixMatch(t *testing.T) {
    reg := NewRegistry(true)
    s1 := NewSession("s1", "l1", []protocol.RouteSpec{{Prefix: "/api", Target: "http://127.0.0.1:1"}}, nil)
    s2 := NewSession("s2", "l2", []protocol.RouteSpec{{Prefix: "/api/v1", Target: "http://127.0.0.1:2"}}, nil)
    s1.SetOnline(true); s2.SetOnline(true)
    if err := reg.Add(s1); err != nil { t.Fatal(err) }
    if err := reg.Add(s2); err != nil { t.Fatal(err) }
    got, r, ok := reg.Match("/api/v1/chat")
    if !ok || got.ID != "s2" || r.Prefix != "/api/v1" { t.Fatalf("got %v %+v %v", got, r, ok) }
    if _, _, ok := reg.Match("/apiary"); ok { t.Fatal("/apiary tidak boleh cocok") }
    if _, _, ok := reg.Match("/nope"); ok { t.Fatal("harus miss") }
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/tunnel -v`
Expected: FAIL — `undefined: NewRegistry`.

- [ ] **Step 3: Implementasi registry**

`ValidateRoutes`: prefix harus diawali `/`, tidak mengandung `..`, `?`, `#`, tidak boleh `/` saja; target harus URL http/https dengan host loopback saat `loopbackOnly`; prefix unik dalam satu sesi (duplikat error); kembalikan error pada pelanggaran. `Session` berisi field `ID`, `TokenLabel`, `Routes []protocol.RouteSpec`, `ws *websocket.Conn`, `streams map[uint64]*stream`, `mu sync.Mutex`, `writeCh chan protocol.Message`, `closed chan struct{}`. `NewSession` mengisi field dan membuat map/channel. `Registry` memegang `map[string]*Session` + `sync.RWMutex`; `Add` menolak ID duplikat; `Match` mencari prefix terpanjang di semua sesi dengan syarat `strings.HasPrefix(path, prefix)` dan (path == prefix atau karakter setelah prefix adalah `/`); kembalikan sesi beserta rutenya. Catatan: sesi offline ditandai `Session.online` bool yang di-set Task 7; `Match` hanya mengembalikan sesi online — sertakan field `online bool` di `Session` sekarang (default false) dan setter `SetOnline(bool)` dipakai Task 7.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/tunnel -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/tunnel
git commit -m "feat: add session registry and longest-prefix route matching"
```

---

### Task 7: Pump WebSocket & multiplex stream (`internal/tunnel/session.go`)

**Files:**
- Create: `tunnelserver/internal/tunnel/session.go`
- Test: `tunnelserver/internal/tunnel/session_test.go`

**Interfaces:**
- Consumes: Task 1 (`protocol.*`), Task 6 (`tunnel.Session`, `tunnel.Registry`).
- Produces: `(*Session).Run(ctx context.Context) error`; `(*Session).RoundTrip(ctx context.Context, req protocol.Message, body io.Reader) (status int, header http.Header, respBody io.ReadCloser, err error)`; `(*Session).Close() error`; `(*Session).SetOnline(bool)`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestRoundTripAndConcurrentStreamsInterleaved(t *testing.T) {
    // server: websocket.Upgrader; baca register, kirim registered, lalu layani 2 request
    // dengan response_start + chunk yang SALING BERSELING + EOF
    s := NewSession("s1", "l1", routes, ws)
    go s.Run(ctx)
    var wg sync.WaitGroup
    for i := 0; i < 2; i++ {
        wg.Add(1); go func(i int) {
            defer wg.Done()
            st, h, body, err := s.RoundTrip(ctx, protocol.Message{V:1, Type:protocol.TypeRequest,
                ID: uint64(i+1), Method:"GET", Path:"/ollama/x", HasBody:false, Headers: http.Header{}}, nil)
            if err != nil || st != 200 { t.Errorf("got %d %v", st, err) }
            b, _ := io.ReadAll(body); if string(b) != fmt.Sprintf("body-%d", i+1) { t.Errorf("got %q", b) }
        }(i)
    }
    wg.Wait()
}

func TestSSEStreamIsFlushedPerChunk(t *testing.T) {
    // client WS mengirim response_start lalu 3 chunk dengan jeda 50ms, EOF di akhir
    // RoundTrip harus mengembalikan body segera setelah response_start (sebelum chunk ke-3)
}

func TestHeartbeatAndMaxStreams(t *testing.T) {
    // kirim ping tiap 10ms, matikan koneksi jika pong tidak balas -> Run kembali error
    // buka 33 stream secara konkuren -> stream ke-33 harus error "max streams"
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/tunnel -v`
Expected: FAIL — `s.Run undefined`.

- [ ] **Step 3: Implementasi session pump**

`Run` menjalankan: (a) goroutine writer tunggal yang mengonsumsi `writeCh`, men-set `SetWriteDeadline(now+writeWait)` lalu `protocol.WriteControl`/`WriteChunk`; (b) ticker ping dan `SetPongHandler` yang memperbarui `SetReadDeadline(now+PongWait)`; (c) loop `ws.ReadMessage()` yang membedakan TextMessage (teruskan byte ke `protocol.DecodeControl`) dan BinaryMessage (`protocol.DecodeChunk`). Dispatch: `request` dari server tidak diharapkan; `response_start` membuat stream dan menutup channel hasil; `stream_error` mengirim error ke stream; `error`/`close` menutup sesi. `RoundTrip` membuat `stream` dengan `id` dari `crypto/rand` (uint64), mendaftarkannya ke map (cek batas `MaxStreams`), menulis frame `request` + potongan body 256 KiB + EOF, lalu menunggu `response_start` dengan `select` pada ctx/deadline; mengembalikan `io.ReadCloser` yang dibaca dari channel potongan (nil = EOF). `Close` menutup `closed`, `ws.Close`, dan menggagalkan semua stream. `SetOnline` mengubah flag yang dipakai `Registry.Match`.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/tunnel -race -v`
Expected: PASS (termasuk `-race`).

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/tunnel
git commit -m "feat: add websocket session pump and request multiplexing"
```

---

### Task 8: Ingress HTTP publik & proxy (`internal/proxy`)

**Files:**
- Create: `tunnelserver/internal/proxy/proxy.go`
- Test: `tunnelserver/internal/proxy/proxy_test.go`

**Interfaces:**
- Consumes: Task 3 (`auth`), Task 4 (`acl`), Task 5 (`ratelimit`), Task 6 (`tunnel.Registry`), Task 7 (`Session.RoundTrip`), Task 9 (`metrics` — gunakan interface `Metrics` lokal agar task ini bisa ditest tanpa Task 9; definisikan `type Metrics interface { IncRequest(status string); ObserveDuration(d time.Duration); AddBytes(dir string, n int64); IncBlocked(reason string) }`).
- Produces: `proxy.Handler`; `proxy.NewHandler(reg *tunnel.Registry, acl *acl.Matcher, rl *ratelimit.Registry, m Metrics, log *slog.Logger, cfg config.Config) http.Handler`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestProxyStreamsSSEWithoutBuffering(t *testing.T) {
    // fake session RoundTrip mengembalikan body reader yang menghasilkan 3 potongan dengan jeda
    // handler harus menulis potongan pertama sebelum potongan ketiga dihasilkan
}
func TestErrorMapping(t *testing.T) {
    cases := []struct{ name string; setup func(); want int }{
        {"no route", ..., 404}, {"acl deny", ..., 403}, {"rate limited", ..., 429},
        {"session offline", ..., 502}, {"stream error", ..., 502},
    }
    // untuk 429 cek header Retry-After != ""
}
func TestHopByHopHeadersStripped(t *testing.T) {
    // fake session merekam protocol.Message; pastikan Connection, Keep-Alive, X-Forwarded-For tidak ada,
    // Host tidak ikut, X-Aitunnel-Session terisi
}
func TestIngressRouteMatching(t *testing.T) {
    // /api/v1/x memilih rute /api/v1; /apiary -> 404
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/proxy -v`
Expected: FAIL — `undefined: NewHandler`.

- [ ] **Step 3: Implementasi proxy**

Handler menerima semua request publik. Urutan: (1) `acl.PublicIP` + `acl.Allowed`, tolak 403 + `IncBlocked("acl")`; (2) `rl.Allow(ip, sessionID, prefix)` — sessionID/prefix belum tahu sebelum match, lakukan match dulu: `reg.Match(r.URL.Path)`, jika miss 404; (3) rate limit dengan `(ip, session.ID, route.Prefix)`, tolak 429 + `Retry-After` + `IncBlocked("rate_limit")`; (4) cek `session.IsOnline`, tolak 502; (5) bangun `protocol.Message` dengan method, path yang sudah di-strip prefix jika `StripPrefix`, raw query, header hasil `sanitizeRequestHeaders`, `HasBody` = `r.ContentLength != 0 || chunked`; (6) panggil `RoundTrip`; (7) tulis status + `sanitizeResponseHeaders` ke `ResponseWriter`, `io.Copy` potongan ke client tanpa buffering, batasi total `MaxResponseBodyBytes` dengan `io.LimitReader`; (8) catat metrik status/durasi/bytes. `sanitizeRequestHeaders` membuang daftar hop-by-hop, menghapus `Host`, menimpa `X-Forwarded-For` dengan IP publik, menambah `X-Forwarded-Proto` (dari `X-Forwarded-Proto` proxy atau "http"), `X-Forwarded-Host` (dari `r.Host`), `X-Aitunnel-Session`. `sanitizeResponseHeaders` membuang hop-by-hop dan tidak meneruskan `Content-Length` (biar Go chunking otomatis).

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/proxy -race -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/proxy
git commit -m "feat: add public HTTP ingress with ACL, rate limit and streaming proxy"
```

---

### Task 9: Monitoring Prometheus & API status/admin

**Files:**
- Create: `tunnelserver/internal/metrics/metrics.go`
- Test: `tunnelserver/internal/metrics/metrics_test.go`
- Create: `tunnelserver/internal/server/admin.go`
- Test: `tunnelserver/internal/server/admin_test.go`

**Interfaces:**
- Consumes: Task 6 (`tunnel.Registry`), Task 3 (`auth.Store`), Task 5 (`ratelimit`).
- Produces: `metrics.Metrics` dengan metode `IncRequest(status string)`, `ObserveDuration(d time.Duration)`, `AddBytes(dir string, n int64)`, `IncBlocked(reason string)`, `SetActiveTunnels(n int)`, `IncWSConnections()`, `Handler() http.Handler`; `metrics.New() *Metrics`. `admin.NewHandler(reg *tunnel.Registry, m *metrics.Metrics, adminStore *auth.Store, clientStore *auth.Store, uptime time.Time) http.Handler`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestMetricsExposition(t *testing.T) {
    m := New(); m.IncRequest("200"); m.IncBlocked("acl"); m.SetActiveTunnels(2)
    rec := httptest.NewRecorder(); m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
    for _, s := range []string{"aitunnel_requests_total", "aitunnel_blocked_total", "aitunnel_tunnels_active"} {
        if !strings.Contains(rec.Body.String(), s) { t.Errorf("metrik %s tidak ada", s) }
    }
}
func TestAdminRequiresBearer(t *testing.T) {
    h := NewHandler(reg, New(), adminStore, clientStore, time.Now())
    rec := httptest.NewRecorder(); h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/tunnels", nil))
    if rec.Code != 401 { t.Fatalf("got %d", rec.Code) }
}
func TestClientCanReadOwnStatus(t *testing.T) {
    // Bearer token client s1 -> GET /api/tunnels/s1/status = 200; /api/tunnels/s2/status = 403
}
func TestAdminCanListAndClose(t *testing.T) {
    // Bearer admin -> GET /api/status, /api/tunnels, DELETE /api/tunnels/s1 -> 200/204
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./internal/metrics ./internal/server -v`
Expected: FAIL — package tidak ada.

- [ ] **Step 3: Implementasi metrics & admin**

Metrics memakai `prometheus.NewRegistry()` (bukan default), `collectors.NewGoCollector()` + `NewProcessCollector`, `promhttp.HandlerFor(reg, ...)` — sesuai hasil Context7. Definisikan `aitunnel_tunnels_active` (Gauge), `aitunnel_ws_connections_total`, `aitunnel_requests_total{tunnel,route,status}`, `aitunnel_request_duration_seconds{tunnel,route}` (HistogramVec), `aitunnel_request_bytes_total{tunnel}` / `aitunnel_response_bytes_total{tunnel}`, `aitunnel_blocked_total{reason}`, `aitunnel_stream_errors_total`. `admin.NewHandler` memakai `http.ServeMux`: pada listener publik hanya `GET /api/tunnels/{id}/status` dengan token client yang harus cocok dengan `session.TokenLabel`; pada listener admin (dipasang oleh Task 10) seluruh `/api/*` dengan token admin. Respons JSON: `{"version":1,"uptime_seconds":..,"tunnels":N,"requests":M,...}`. `DELETE` memanggil `reg.Remove` dan `session.Close`.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelserver && go test ./internal/metrics ./internal/server -race -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver/internal/metrics tunnelserver/internal/server
git commit -m "feat: add Prometheus metrics and status/admin API"
```

---

### Task 10: Wiring `main`, graceful shutdown, dokumentasi

**Files:**
- Create: `tunnelserver/cmd/tunnelserver/main.go`
- Create: `tunnelserver/go.mod`, `tunnelserver/README.md`, `tunnelserver/Dockerfile`, `tunnelserver/.github/workflows/release.yml`
- Test: `tunnelserver/cmd/tunnelserver/main_test.go` (smoke: `go build` + `config.Load` + `admin.NewHandler` tidak panic)

**Interfaces:**
- Consumes: semua task sebelumnya.
- Produces: binary `tunnelserver`; flag `-config <path>`; endpoint WS di `protocol.ControlPath`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestBuildAndConfigSmoke(t *testing.T) {
    c, err := config.Load("")
    if err != nil { t.Fatal(err) }
    if err := c.Validate(); err != nil { t.Fatal(err) }
    // jalankan `go build -o /tmp/tunnelserver ./cmd/tunnelserver` via os/exec, cek exit 0
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelserver && go test ./cmd/tunnelserver -v`
Expected: FAIL — file main belum ada / build error.

- [ ] **Step 3: Implementasi main & wiring**

Deklarasikan `var version = "dev"` di package `main` agar `-ldflags "-X main.version=..."` dari workflow release bisa mengisinya. `main`: parse flag `-config`; `config.Load`; `auth.NewStore(c.TokenHashes)`; admin store dari `c.AdminTokenHash`; `acl.NewMatcher`; `ratelimit.NewRegistry`; `metrics.New`; `tunnel.NewRegistry(!c.AllowNonLoopbackTargets)`. Dua `http.Server`: publik (`c.Listen`) dengan mux: `protocol.ControlPath` → upgrade via `websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}, CheckOrigin: ...}` (terima Origin kosong, atau Origin yang hostnya ada di `c.AllowedOrigins`), verifikasi Bearer, baca `register` pertama, `ValidateRoutes`, buat `Session`, `reg.Add`, kirim `registered` dengan `session_id` + `base_url`, jalankan `session.Run(ctx)`; selain itu `proxy.NewHandler(...)` + `/api/tunnels/{id}/status` + `/metrics`. Admin (`c.AdminListen`) → `admin.NewHandler`. Signal handler `SIGINT`/`SIGTERM`: `Shutdown` dengan timeout 10s, `reg.Remove` semua sesi, `rl.Stop()`. Tulis README (cara generate hash token, contoh Caddy/Nginx wildcard, contoh `--route` client) dan Dockerfile (multi-stage, non-root, expose 8080/9090). Salin `.github/workflows/release.yml` yang sudah disediakan: build lintas-platform saat push tag `v*`, upload artifact, buat draft release berisi checksum dan cuplikan `CHANGELOG.md` (opsional).

- [ ] **Step 4: Jalankan test & build, pastikan lulus**

Run: `cd tunnelserver && go test ./... -race -v && go build ./...`
Expected: PASS semua package.

- [ ] **Step 5: Commit**

```bash
git add tunnelserver
git commit -m "feat: wire server main, graceful shutdown and deployment docs"
```
