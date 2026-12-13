# Roadmap Pengembangan RaylTunnel

| | |
|---|---|
| **Tanggal** | 2026-12-11 |
| **Cakupan** | `tunnelclient/` dan `tunnelserver/` |
| **Status** | Rencana disetujui untuk dibuat; implementasi menyusul per fase |
| **Keputusan kunci** | Lisensi **MIT**; konflik prefix **ditolak saat register** (tanpa ubah protokol v1); protokol v1 dibekukan |
| **Referensi lama** | `tunnelclient/docs/superpowers/plans/`, `tunnelserver/docs/superpowers/plans/` (berada di `.gitignore`) |

---

## 1. Ringkasan eksekutif

Kedua repo sudah merupakan implementasi **v1 yang matang**, bukan proyek baru: wire protocol `rayltunnel.1` dibekukan dengan *golden vector* yang identik di dua repo, CI menjalankan `gofmt`/`go vet`/`go test -race`, integration test lintas repo sudah ada, workflow rilis membangun 5 platform, dan README dokumentasi lengkap. Karena itu, rencana ke depan difokuskan pada **hardening keamanan, multi-tenant, reliabilitas, observability, dan tata kelola repo**, bukan pembangunan fitur dasar.

Tujuan akhir:RaylTunnel dapat dipakai untuk banyak tenant pada satu server publik tanpa tabrakan rute, tanpa kebocoran informasi operasional, tahan terhadap restart dan klien lambat, serta mudah di-deploy dan dikontribusikan.

---

## 2. Kondisi saat ini (bukti dari kode)

### 2.1 Struktur & toolchain
- Dua repo Go terpisah, module `github.com/rialsoft/tunnelclient` dan `github.com/rialsoft/tunnelserver`, keduanya di Go 1.23.
- Dependensi: `gorilla/websocket v1.5.3`, `gopkg.in/yaml.v3 v3.0.1`; server menambah `prometheus/client_golang v1.20.5`.
- `Makefile` identik: `build`, `test`, `vet`, `fmt`, `clean`.
- `.github/workflows/ci.yml`: `gofmt`, `go vet`, `go test ./... -race -timeout 120s`; CI server checkout repo client untuk `integration/e2e_test.go`.
- `.github/workflows/release.yml`: build `linux/amd64`, `linux/arm64`, `windows/amd64`, `darwin/amd64`, `darwin/arm64`; checksum SHA-256; release draft. Sudah berisi logika `awk` untuk `CHANGELOG.md`, tetapi file tersebut belum ada.
- `install.sh`, `Dockerfile` (server), `config.example.yaml`, `assets/banner.webp` sudah ada.
- Tidak ada `LICENSE`, `CONTRIBUTING.md`, `CHANGELOG.md`, `ARCHITECTURE.md`, atau `ROADMAP.md` di kedua repo (belum ada sebelum dokumen ini).
- Tidak ada `graphify-out/` di workspace, sehingga graphify tidak dipakai dalam analisis ini.

### 2.2 Protokol & kontrak
- `internal/protocol/protocol.go`, `internal/protocol/protocol_test.go`, `internal/protocol/testdata/contract.json` **identik byte-for-byte** di kedua repo.
- Konstanta: `Version = 1`, `Subprotocol = "rayltunnel.1"`, `ControlPath = "/_rayltunnel/connect"`, `MaxControlFrameBytes = 1<<20`, `MaxChunkBytes = 256<<10`, `IDBytes = 8`.
- Tipe frame: `register`, `registered`, `request`, `response_start`, `stream_error`, `error`, `close`.
- Alur: satu WebSocket kontrol per sesi; body dikirim sebagai frame biner `[uint64 ID big-endian][chunk]`; chunk kosong = EOF; chunk antar ID boleh berseling.

### 2.3 Arsitektur yang berjalan
- **Client**: `internal/config` (flag/YAML/env), `internal/client/session.go` (dial, auth, register, heartbeat, reconnect backoff 1s→60s ±20%), `internal/client/multiplexer.go` (demux per-request, single writer), `internal/client/forwarder.go` (HTTP/SSE ke target loopback), `internal/cli/cli.go` (`connect`/`status`, state `~/.rayltunnel/session.json` 0600 tanpa token).
- **Server**: `internal/auth` (hash `sha256:<salt>:<digest>`, constant-time), `internal/acl` (CIDR whitelist/blacklist + XFF), `internal/ratelimit` (token bucket per-IP dan per-(sesi,rute)), `internal/tunnel` (registry + session pump), `internal/proxy` (ingress publik), `internal/metrics` (Prometheus registry privat), `internal/server` (status/admin API), `cmd/tunnelserver/main.go` (wiring dua listener).
- Keamanan existing: SSRF protection (target wajib loopback), admin listener wajib loopback + token terpisah, batas body/stream, origin check, header sanitization, token tidak pernah dilog.

### 2.4 Riwayat kerja
Commit terakhir menunjukkan fase implementasi dan perbaikan sudah selesai, antara lain: `docs: explain token flow and report handshake failures`, `fix: reject root prefix...`, `test: pin rayltunnel wire contract with golden vectors`, `test: add cross-repo end-to-end tunnel test`, `fix: map stream errors by sentinel instead of message text`, `fix: return 502 for recently disconnected tunnels`. Kedua working tree bersih.

---

## 3. Keputusan desain (terkunci)

1. **Lisensi MIT** di kedua repo; teks lisensi standar, copyright `2026 Rayel`.
2. **Konflik prefix ditolak saat register.** Tidak ada namespace per token dan tidak ada routing subdomain di fase ini. Alasan: menyelesaikan ambiguitas dengan perubahan paling kecil dan tanpa mengubah protokol v1. Nested prefix (`/api` dan `/api/v1`) tetap diizinkan karena *longest-prefix match* sudah benar.
3. **Protokol v1 dibekukan** sampai Fase 3. Setiap perubahan kontrak wajib commit berpasangan di kedua repo.
4. **Perencanaan dulu, implementasi belakangan.** Dokumen ini adalah acuan; eksekusi per fase dilakukan setelah fase sebelumnya dinyatakan selesai.

---

## 4. Temuan berbasis kode yang menjadi dasar rencana

| # | Temuan (lokasi) | Dampak | Tindakan |
|---|---|---|---|
| F1 | `/metrics` dipasang di listener publik — `tunnelserver/cmd/tunnelserver/main.go:118` | ID sesi, prefix rute, dan volume traffic bisa dibaca publik | Fase 0: pindah ke admin-only + test regresi |
| F2 | `Registry.Add` hanya menolak duplikat **ID sesi**, bukan prefix — `tunnelserver/internal/tunnel/registry.go:123-134` | Dua klien bisa mendaftar prefix sama; `Match` (`:173-192`) memilih salah satu secara non-deterministik | Fase 1: prefix ownership + reject/evict |
| F3 | Grace offline `2 * time.Second` hard-coded di `main.go:257`; seluruh state di memory | Perilaku tidak tunable; semua tunnel hilang saat restart server | Fase 1/2: tunable + drain + chaos test |
| F4 | `DeliveryTimeout` 2s memutus **seluruh sesi** bila satu stream lambat — `registry.go:79`, `internal/tunnel/session.go:249-265`, `:274-292` | Satu klien/stream lambat menggagalkan request lain pada sesi yang sama | Fase 2: isolasi kegagalan per-stream |
| F5 | `NewForwarder(_ config.Config, ...)` mengabaikan config — `tunnelclient/internal/client/forwarder.go:38`, transport default `:45-51` (`MaxIdleConnsPerHost = 2`) | Churn koneksi saat banyak SSE paralel ke host loopback sama | Fase 2: transport tunable via YAML/flag |
| F6 | Batas stream client `maxConcurrentStreams = 32` hard-coded — `tunnelclient/internal/cli/cli.go:24` vs `limits.max_streams` server | Bisa mismatch; server sudah balas 503 via `ErrMaxStreams` | Fase 2: dokumentasikan + negosiasi di Fase 3 |
| F7 | Error text dari peer masuk log — `tunnelserver/internal/proxy/proxy.go:157` (`"error", err`) | Teks peer-controlled di log (log injection / kebocoran info) | Fase 1: sanitasi |
| F8 | `CHANGELOG.md` dibutuhkan `release.yml`, tapi belum ada; tidak ada `LICENSE`/`CONTRIBUTING.md` | Tata kelola & rilis kurang rapi | Fase 0 |
| F9 | `docs/superpowers/plans/*` ter-ignore | Kontributor baru tidak melihat arsitektur & arah pengembangan | Fase 0: `ARCHITECTURE.md` + `ROADMAP.md` tracked |
| F10 | `go.mod`: client `go 1.23`, server `go 1.23.0` | Drift versi kecil | Fase 0 |

---

## 5. Constraint & aturan main

- Branch `main` saja; identitas commit `Rayel <rialsoft@gmail.com>`; push hanya setelah matriks verifikasi lolos.
- Branding tetap `RaylTunnel`, `RAYLTUNNEL_*`, `rayltunnel_*`, `rayltunnel.1`, `/_rayltunnel/connect`, `X-Rayltunnel-Session`, `~/.rayltunnel`. Tidak boleh ada string dari nama proyek lama di source yang dilacak.
- `internal/protocol/protocol.go`, `protocol_test.go`, `testdata/contract.json` **identik byte-for-byte** di dua repo. Perubahan salah satu wajib disalin ke repo lain dalam commit berpasangan.
- Token mentah hanya di handshake client (`Authorization: Bearer`); server hanya menyimpan hash; token dilarang masuk log, error, atau state file.
- TLS tetap tanggung jawab reverse proxy; XFF harus di-*overwrite* (bukan di-append) oleh proxy.
- Setiap task diakhiri commit; setiap fase diakhiri matriks verifikasi penuh.

---

## 6. Rencana per fase

### Fase 0 — Fondasi repo & quick wins
**Estimasi:** 1–2 hari · **Dependensi:** tidak ada

| Task | File | Detail |
|---|---|---|
| 0.1 Lisensi MIT | `LICENSE` (kedua repo) | Teks MIT standar, `Copyright (c) 2026 Rayel` |
| 0.2 Tata kelola | `CONTRIBUTING.md` (kedua) | Branch `main`, identitas commit, `make test/vet/fmt`, aturan commit berpasangan untuk protokol, cara menjalankan e2e |
| 0.3 Changelog | `CHANGELOG.md` (kedua) | Format `## [vX.Y.Z] - YYYY-MM-DD` agar `awk` di `release.yml` bekerja |
| 0.4 Dokumentasi publik | `ARCHITECTURE.md`, `ROADMAP.md` (kedua) | Ringkas rencana lama yang ter-ignore; ROADMAP = dokumen ini |
| 0.5 Metrik privat | `tunnelserver/cmd/tunnelserver/main.go:118`, `:112-123` | Ekstrak helper `newPublicMux()` / `newAdminMux()` agar bisa ditest; hapus handler `/metrics` dari mux publik; biarkan `/metrics` hanya di admin mux |
| 0.6 Samakan modul | `go.mod` (kedua) | `go 1.23.0` |

**Test baru**
- `tunnelserver/cmd/tunnelserver/main_test.go`: `TestMetricsNotOnPublicListener` (GET `/metrics` ke public mux → 404/405) dan `TestMetricsOnAdminListener` (→ 200).

**Definition of done**
- `gofmt -l .` kosong, `go vet`, `go test ./... -race -timeout 120s`, e2e lintas repo lolos, `cmp` tiga file protokol tanpa output.

---

### Fase 1 — Keamanan & multi-tenant
**Estimasi:** 1–2 minggu · **Dependensi:** Fase 0

#### 1.1 Prefix ownership (F2)
File: `tunnelserver/internal/tunnel/registry.go`, `tunnelserver/cmd/tunnelserver/main.go`

Perilaku baru untuk `Registry.Add(s)`:
1. Pertahankan penolakan duplikat ID sesi.
2. Untuk tiap `route` pada sesi baru, cari sesi lain yang memiliki `route.Prefix` **persis sama**.
3. Jika pemiliknya **online** → kembalikan error `session_conflict` yang menyebut prefix; `main.go` mengirim frame `error` dengan `code: "bad_routes"`/`session_conflict` dan menutup WS.
4. Jika pemiliknya **offline** (masih dalam grace 2 detik) → `Remove` sesi lama lebih dulu, lalu daftarkan sesi baru. Ini mencegah reconnect gagal menunggu grace berakhir.
5. Nested prefix tidak dianggap konflik (`/api` dan `/api/v1` boleh coexist, yang terpanjang menang).
6. Opsional: simpan indeks `prefix -> sessionID` di `Registry` agar pengecekan O(1); pastikan diperbarui di `Add` dan `Remove`.

Test:
- `TestAddRejectsDuplicatePrefix` — dua sesi online dengan `/ollama` → error.
- `TestAddAllowsNestedPrefix` — `/api` + `/api/v1` → sukses, `Match("/api/v1/x")` pilih yang terpanjang.
- `TestAddTakesOverOfflineSession` — sesi lama `SetOnline(false)`, sesi baru prefix sama → sukses, sesi lama terhapus.
- E2E (`integration/e2e_test.go`): dua klien dengan token sama; klien kedua register `/ollama` ditolak; request publik tetap dilayani klien pertama.

#### 1.2 Rotasi token tanpa restart
File: `tunnelserver/cmd/tunnelserver/main.go`, `internal/server/admin.go`, `internal/config/config.go`

- Refactor `api` (main.go:170) agar store/hash, ACL matcher, dan limiter bisa ditukar atomik (`atomic.Pointer` atau holder dengan `sync.RWMutex`).
- Handler `SIGHUP`: muat ulang config, bangun `auth.NewStore`, `acl.NewMatcher`, `ratelimit.NewRegistry` baru, lalu swap atomik. Jika reload gagal, pertahankan state lama dan log error.
- `ratelimit.Registry` lama di-`Stop()` setelah swap; Yang baru dipakai handler berikutnya.
- Documentasi di README: prosedur rotasi token.

Test:
- `TestReloadTokenHashesOnSIGHUP`: tulis config dengan hash A, jalankan `run()` di goroutine, kirim `SIGHUP`, ganti file ke hash B, kirim `SIGHUP` lagi; token A ditolak, token B diterima tanpa restart. (Bisa disederhanakan dengan test pada helper `reload()` murni agar tidak bergantung pada sinyal OS.)

#### 1.3 Sanitasi input peer (F7)
File: `tunnelserver/internal/tunnel/session.go`, `internal/proxy/proxy.go`

- Tambah `sanitizeLogText(s string) string`: buang character kontrol (`\n`, `\r`, `\x00`, ESC, Unicode control), trim spasi, batasi panjang (mis. 512 byte, sertakan penanda pemotongan).
- Terapkan pada `StreamError.Message` dan `client error` sebelum masuk `slog` dan sebelum menjadi pesan respons generik.
- Status HTTP tetap ditentukan oleh sentinel error (`errors.Is`), bukan teks — pertahankan perilaku `mapRoundTripError` (proxy.go:260-274).

Test:
- `TestPeerErrorMessageSanitized`: peer kirim `stream_error` dengan newline + ANSI escape + kata "timeout"; log tidak mengandung character kontrol; status tetap 502, bukan 504.

#### 1.4 Health, readiness, drain (F3)
File: `main.go`, `internal/proxy/proxy.go`, `internal/server/admin.go`

- `GET /healthz` di listener publik: `200 {"status":"ok"}` tanpa detail internal.
- `GET /readyz` di listener admin: `200` saat normal, `503` saat drain.
- `POST /api/drain` dan `POST /api/undrain` di admin (Bearer admin): set/clear flag drain atomik di `api`.
- Proxy: jika drain aktif, tolak request baru dengan `503 Service Unavailable` + `Retry-After` sebelum ACL/rate limit/match; stream yang sudah aktif tetap berjalan.
- Shutdown: set drain → tunggu in-flight selesai dengan timeout 10 detik (pakai `WaitGroup` atau gauge request aktif) → `Shutdown` dua server → tutup sesi → `SetActiveTunnels(0)`.
- Jadikan grace 2 detik sebagai konfigurasi `offline_grace` (default `2s`) di YAML/env `RAYLTUNNEL_OFFLINE_GRACE`.

Test:
- `TestDrainRejectsNewRequestsButKeepsStreams`: SSE aktif, set drain, request baru 503, chunk SSE tetap terkirim sampai EOF.
- E2E: drain saat SSE aktif → SSE selesai; setelah undrain request baru 200.

**Definition of done Fase 1**
- Tidak ada dua sesi online dengan prefix identik; reconnect tidak perlu menunggu 2 detik.
- Rotasi token berhasil tanpa restart; log bersih dari teks peer berbahaya.
- Drain/health/readiness terverifikasi; `go test ./... -race` + e2e lolos.

---

### Fase 2 — Reliabilitas & performa
**Estimasi:** 1–2 minggu · **Dependensi:** Fase 1

#### 2.1 Isolasi backpressure (F4)
File: `tunnelserver/internal/tunnel/session.go`, `internal/metrics/metrics.go`

- Saat `finishStart`/`deliver` mengalami `deliveryTimeout`: **jangan** `s.stop(err)`. Cukup selesaikan stream itu dengan `ErrStreamTimeout` (kirim ke `st.errs` / `st.start`), hapus stream dari map, dan biarkan sesi tetap hidup.
- Perbesar/parameterisasi `DeliveryTimeout` via config (`delivery_timeout`, default `2s`).
- Tambah metrik `rayltunnel_stream_errors_total{reason="backpressure"}` (label reason: `backpressure`, `peer`, `transport`).
- Pastikan `streamBody.Read` mengembalikan error tersebut ke proxy, sehingga proxy memetakan ke 504 untuk stream itu saja.

Test:
- `TestSlowStreamDoesNotKillSession`: dua stream aktif; stream A tidak dibaca sampai timeout; stream B tetap menerima response 200.
- `TestBackpressureMetricIncremented`.

#### 2.2 Transport client tunable (F5)
File: `tunnelclient/internal/config/config.go`, `internal/client/forwarder.go`, `config.example.yaml`

- Tambah field config: `max_idle_conns_per_host` (default 32), `max_conns_per_host` (default 0 = unlimited), serta flag/env bila perlu.
- Ubah `NewForwarder(cfg config.Config, ...)` (hapus `_`) dan pakai nilai tersebut di `http.Transport`; pertahankan `DisableCompression: true` dan `Timeout: 0` untuk SSE.
- Pastikan `ResponseHeaderTimeout` **tidak** diset (akan memutus SSE yang lama menunggu header).
- Documentasi penjelasan di README client.

Test:
- `TestForwarderUsesConfiguredTransport`: transport memiliki `MaxIdleConnsPerHost` sesuai config.
- E2E: 20 stream SSE paralel ke satu host loopback → semua selesai tanpa error.

#### 2.3 Sinkronisasi batas stream (F6)
- Dokumentasikan bahwa `maxConcurrentStreams = 32` di client harus sama dengan `limits.max_streams` server; server mengembalikan 503 saat penuh.
- Negosiasi otomatis ditunda ke Fase 3 (mengubah payload `registered`, sehingga perlu perubahan protokol berpasangan).

#### 2.4 Chaos & benchmark
- `integration/e2e_test.go`: matikan/restart server saat SSE aktif → klien reconnect dengan backoff, state file diperbarui dengan session ID baru, tidak ada goroutine bocor (`goleak` opsional atau cek `runtime.NumGoroutine`).
- `internal/client/multiplexer_test.go` / `internal/proxy/proxy_test.go`: `BenchmarkMultiplexerInterleaved`, `BenchmarkProxyStreaming` sebagai baseline regresi.

**Definition of done Fase 2**
- Satu stream lambat tidak memutus sesi; koneksi loopback tidak churn pada beban paralel; reconnect terverifikasi; benchmark tercatat.

---

### Fase 3 — Opsional: evolusi protokol v2
**Estimasi:** ±1 bulan · **Dependensi:** Fase 1–2 stabil · **Syarat khusus:** commit berpasangan + golden vector

- Negosiasi subprotokol: server menerima `rayltunnel.1` **dan** `rayltunnel.2`; client default `.2` dengan fallback `.1`.
- Field baru di `Message`: `trace_id`, `client_id`, `started_at` (opsional, `omitempty`).
- Server mengumumkan `max_streams` dan `offline_grace` di frame `registered` agar client bisa sinkron (menyelesaikan F6 secara proper).
- Kompresi chunk opsional untuk SSE/JSON (negosiasi per koneksi).
- Kuota & prioritas per token di rate limiter; routing host/subdomain **hanya jika** reject-duplicate-prefix tidak cukup.
- Golden vector v1 tetap diuji; `contract.json` diperbarui dengan vector v2 tetapi vector lama tetap dipertahankan.

**Definition of done Fase 3**
- Client v1 dan v2 bisa coexist pada server yang sama; semua test kontrak lama lolos.

---

### Fase 4 — Observability & operasional
**Estimasi:** 1–2 minggu · **Dependensi:** Fase 1

- `docker-compose.yml` referensi: `tunnelserver` + Caddy (TLS terminasi & XFF overwrite) + Prometheus + Grafana + dashboard siap pakai.
- Audit log terstruktur untuk aksi admin: `DELETE /api/tunnels/{id}`, drain/undrain, reload token. Field: timestamp, actor (token label), action, target, result — tanpa token mentah.
- CI tambahan: `govulncheck`, Dependabot/Renovate, SBOM, opsional cosign untuk artifact rilis.
- Versioning API: `/api/v1/status`, `/api/v1/tunnels`, ... + spesifikasi OpenAPI; endpoint lama tetap kompatibel satu rilis.

---

### Fase 5 — Distribusi & ekosistem
**Estimasi:** 1–2 minggu · **Dependensi:** Fase 4

- Unit `systemd` (Linux) dan `launchd` (macOS); opsi `install --service` pada `install.sh`.
- Hardening Dockerfile: non-root, read-only rootfs, healthcheck; publish image ke GHCR.
- Dokumentasi: panduan reverse proxy aman (contoh Caddy/Nginx dengan XFF overwrite), troubleshooting lanjutan, contoh deployment produksi multi-tenant.

---

## 7. Detail teknis pendukung

### 7.1 Pseudocode prefix ownership
```go
func (r *Registry) Add(s *Session) error {
    r.mu.Lock()
    defer r.mu.Unlock()
    if _, exists := r.sessions[s.ID]; exists {
        return fmt.Errorf("duplicate session id %q", s.ID)
    }
    for _, id := range r.conflicts(s.Routes) { // prefix persis sama
        if old := r.sessions[id]; old != nil && !old.IsOnline() {
            delete(r.sessions, id) // reconnect: ambil alih prefix
        } else if old != nil {
            return fmt.Errorf("prefix %q already owned by session %s",
                conflictingPrefix, id)
        }
    }
    r.sessions[s.ID] = s
    return nil
}
```
`conflicts` harus membandingkan prefix persis (`==`), bukan `strings.HasPrefix`, agar nested prefix tetap diizinkan. `main.go` menerjemahkan error menjadi frame `error` sebelum `registered` ditulis.

### 7.2 Pola reload atomik
```go
type api struct {
    state atomic.Pointer[apiState] // {clientStore, adminStore, aclMatcher, limiter}
    ...
}
func (a *api) reload(cfg config.Config) error {
    next, err := buildState(cfg) // validasi dulu, jangan setengah jadi
    if err != nil { return err }
    old := a.state.Swap(next)
    if old != nil { old.limiter.Stop() }
    return nil
}
```

### 7.3 Pola drain
```go
type api struct {
    draining atomic.Bool
    inflight sync.WaitGroup
}
// proxy: if a.draining.Load() { 503 + Retry-After; return }
// shutdown: draining.Store(true); waitInflight(10*time.Second); Shutdown(...)
```

### 7.4 Isolasi backpressure
```go
case <-timer.C:
    err := tagged(ErrStreamTimeout, fmt.Errorf("timed out delivering chunk for stream %d", id))
    s.finishStream(id, err) // gagalkan SATU stream, jangan s.stop(err)
    return nil
```

---

## 8. Urutan eksekusi & dependensi

```
Fase 0 ──> Fase 1 ──> Fase 2 ──> Fase 3 (opsional)
              │
              └──────> Fase 4 ──> Fase 5
```

- Fase 0 dan sebagian Fase 1 (dokumentasi, metrik) bisa dikerjakan paralel.
- Fase 3 hanya setelah Fase 2 stabil karena menyentuh kontrak protokol.
- Fase 4 bisa mulai setelah Fase 1 (butuh drain & sanitasi log).

---

## 9. Matriks verifikasi (jalan di root workspace)

```bash
# Kedua repo
cd tunnelserver && test -z "$(gofmt -l .)" && go vet ./... && go test ./... -race -timeout 120s
cd ../tunnelclient && test -z "$(gofmt -l .)" && go vet ./... && go test ./... -race -timeout 120s

# Kontrak identik (harus tanpa output)
cmp tunnelserver/internal/protocol/protocol.go tunnelclient/internal/protocol/protocol.go
cmp tunnelserver/internal/protocol/protocol_test.go tunnelclient/internal/protocol/protocol_test.go
cmp tunnelserver/internal/protocol/testdata/contract.json tunnelclient/internal/protocol/testdata/contract.json

# E2E lintas repo
cd tunnelserver && RAYLTUNNEL_CLIENT_DIR=../tunnelclient go test ./integration -v -timeout 180s

# Branding & docs ter-ignore
# Tidak boleh ada string nama proyek lama di file terlacak (lihat CONTRIBUTING.md)
git -C tunnelserver check-ignore docs && git -C tunnelclient check-ignore docs
```

---

## 10. Risiko & mitigasi

| Risiko | Mitigasi |
|---|---|
| Reject duplicate prefix membuat reconnect gagal saat grace 2 detik | Evik sesi offline dan izinkan takeover (Fase 1.1) |
| Reload token gagal di tengah jalan | Validasi penuh sebelum `Swap`; state lama dipertahankan |
| Drain membuat request lama menunggu terlalu lama | Timeout 10 detik + `Retry-After`; metrik in-flight |
| Perubahan protokol v2 memecah klien lama | Negosiasi subprotokol; golden vector v1 tetap diuji; rollout bertahap |
| Isolasi backpressure menyebabkan stream bocor | `defer removeStream(id)` di semua cabang; test `-race` + goroutine count |
| Label metrik tinggi kardinalitas | Gunakan `token_label` (8 hex hash), bukan token mentah atau IP per request |

---

## 11. Lampiran: file kunci

| Area | Server | Client |
|---|---|---|
| Entrypoint | `cmd/tunnelserver/main.go` | `cmd/tunnelclient/main.go` |
| Konfigurasi | `internal/config/config.go` | `internal/config/config.go` |
| Protokol | `internal/protocol/protocol.go` | `internal/protocol/protocol.go` |
| Sesi WS | `internal/tunnel/session.go` | `internal/client/session.go` |
| Multiplex | `internal/tunnel/session.go` | `internal/client/multiplexer.go` |
| Forward/proxy | `internal/proxy/proxy.go` | `internal/client/forwarder.go` |
| Registry | `internal/tunnel/registry.go` | — |
| Auth/ACL/Rate | `internal/auth`, `internal/acl`, `internal/ratelimit` | — |
| Metrik/Admin | `internal/metrics`, `internal/server` | — |
| CLI/state | — | `internal/cli/cli.go` |
| E2E | `integration/e2e_test.go` | — |

> Dokumen ini adalah rencana. Belum ada perubahan kode yang dilakukan untuk mengimplementasikannya. Mulai eksekusi dari Fase 0 setelah siap.
