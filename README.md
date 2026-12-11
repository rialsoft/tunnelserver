![RaylTunnel server](assets/banner.webp)

# tunnelserver

Server for RaylTunnel: authenticated WebSocket sessions that multiplex public HTTP requests to a client-side local service (Ollama, a dev server, etc.).

Client repository: [rialsoft/tunnelclient](https://github.com/rialsoft/tunnelclient).

## Installation

Install the latest published release:

```sh
curl -fsSL https://raw.githubusercontent.com/rialsoft/tunnelserver/main/install.sh | sh
```

The script detects Linux/macOS and amd64/arm64, verifies the SHA-256 checksum, and installs to `/usr/local/bin`. If that directory is not writable it falls back to `~/.local/bin` and prints a PATH hint. Set `RAYLTUNNEL_INSTALL_DIR` to override the destination. It needs only `curl` or `wget`, plus `sha256sum` (Linux, including RHEL/CentOS/Fedora) or `shasum` (macOS) — no `jq`, Homebrew, or sudo required.

### Quick start after install

```sh
tunnelserver -hash 'my-secret-token'   # prints sha256:<salt>:<digest>
# put that hash in token_hashes in config.yaml, then start the server:
tunnelserver -config config.yaml
```

## Features

- One WebSocket control connection per client; uint64-tagged binary chunks allow interleaved streams and streaming SSE responses.
- Salted SHA-256 bearer tokens, verified in constant time. Raw tokens are never logged.
- Longest-prefix public routing with optional prefix stripping.
- Per-IP ACL (whitelist/blacklist, IPv4/IPv6) and two-scope token-bucket rate limiting with `Retry-After`.
- SSRF protection: route targets must be loopback unless explicitly allowed.
- Separate loopback-only admin listener with its own Bearer token.
- Prometheus metrics on a private registry, plus a small JSON status/admin API.

## Build and run

```sh
go build -o tunnelserver ./cmd/tunnelserver
./tunnelserver -config config.example.yaml
```

Flags: `-config <path>`, `-hash <token>` (prints a salted hash), `-version`.

Generate a token hash and put it in `token_hashes` (client) or `admin_token_hash` (admin):

```sh
./tunnelserver -hash 'my-secret-token'
# sha256:<32 hex salt>:<64 hex digest>
```

Environment overrides: `RAYLTUNNEL_LISTEN`, `RAYLTUNNEL_ADMIN_LISTEN`, `RAYLTUNNEL_ADMIN_TOKEN_HASH`, `RAYLTUNNEL_TOKEN_HASHES` (comma-separated), `RAYLTUNNEL_BASE_URL`, `RAYLTUNNEL_ALLOW_NON_LOOPBACK`.

Defaults: public `:8080`, admin `127.0.0.1:9090`, 32 MiB request / 64 MiB response bodies, 32 concurrent streams, 30s ping / 60s pong wait / 120s stream idle timeout.

## Client

```sh
tunnelclient connect \
  -server https://tunnel.example.com \
  -token "$RAYLTUNNEL_TOKEN" \
  -route /ollama=http://127.0.0.1:11434
```

The client turns this base URL into the WebSocket control URL
`wss://tunnel.example.com/_rayltunnel/connect` automatically.

Requests to `https://tunnel.example.com/ollama/v1/chat` arrive at the client as `POST /v1/chat` (because `strip_prefix: true`). Add `--route /api=http://127.0.0.1:3000:nostrip` to keep the prefix.

## Reverse proxy (TLS termination)

The Go process listens on plain HTTP. Terminate TLS in Caddy or Nginx. **The reverse proxy must overwrite (not append to) `X-Forwarded-For`**: clients can freely set that header, and a value appended by a proxy such as `$proxy_add_x_forwarded_for` can otherwise spoof the public IP used by ACLs, rate limiting and upstream headers. `trusted_proxies` only controls whether the immediate TCP peer may supply the header at all; the server scans the chain from the right, skipping entries in trusted CIDRs, so proxies must replace the chain with the single real peer IP.

Caddy:

```caddyfile
tunnel.example.com {
    reverse_proxy 127.0.0.1:8080 {
        header_up X-Forwarded-For {client_ip}
    }
}
```

Nginx:

```nginx
server {
    listen 443 ssl;
    server_name tunnel.example.com;
    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_buffering off;   # required for SSE
    }
}
```

Configure `trusted_proxies` with the loopback CIDR so the overwritten `X-Forwarded-For` is honoured; otherwise the TCP peer IP is used. If `trusted_proxies` is empty, no forwarded header is honoured.

## Access control: whitelist and blacklist

Both lists contain CIDR blocks (IPv4 and IPv6 both work). The rules are:

- `blacklist` is evaluated first and always wins — an IP present in both lists is denied.
- An empty `whitelist` allows every IP except those explicitly blacklisted. A non-empty whitelist allows **only** matching IPs.
- The IP used is the real public client IP. `X-Forwarded-For` is consulted only when the immediate TCP peer falls inside `trusted_proxies`; the chain is then scanned from the right, skipping trusted hops. A spoofed leftmost value is therefore ignored. This is why the proxy must **overwrite** XFF, as shown above.
- A denied request returns `403 Forbidden` and increments `rayltunnel_blocked_total{reason="acl"}`.

Example — allow the office range and a VPN subnet, but deny one noisy host even though it is inside the allowed range:

```yaml
trusted_proxies:
  - "127.0.0.1/32"

acl:
  whitelist:
    - "203.0.113.0/24"      # office
    - "2001:db8:abcd::/48"  # VPN
  blacklist:
    - "203.0.113.42/32"     # blacklist wins over the whitelist
```

Save it as `server.yaml`, run `./tunnelserver -config server.yaml`, then observe:

```sh
curl -i https://tunnel.example.com/ollama/api/tags   # 403 from a denied IP
curl -s http://127.0.0.1:9090/metrics | grep rayltunnel_blocked_total
```

Leaving both lists empty disables filtering (the default). Invalid CIDR entries prevent startup instead of being silently ignored.

## Rate limiting

Every public request is checked against two independent token buckets:

| Scope | Bucket key | YAML keys | Default |
|---|---|---|---|
| Global per public IP | client IP | `global_per_ip_rate`, `global_per_ip_burst` | `100` tokens/s, burst `200` |
| Per tunnel and route | session ID + route prefix | `per_tunnel_rate`, `per_tunnel_burst` | `50` tokens/s, burst `100` |

- `..._rate` is the number of tokens refilled per second; `..._burst` is the maximum number of tokens a bucket can hold, so it also sets the size of an instantaneous burst.
- A request consumes one token from **both** buckets. When either bucket is empty the server returns `429 Too Many Requests` with a `Retry-After` header in seconds and increments `rayltunnel_blocked_total{reason="rate_limit"}`.
- Buckets are created on first use and removed after 10 minutes of inactivity; cleanup runs once a minute.
- Setting a rate or burst to `0` disables that bucket (unlimited), which is useful in a fully trusted LAN.

Example — tighter limits for a public demo:

```yaml
rate_limit:
  global_per_ip_rate: 5
  global_per_ip_burst: 10
  per_tunnel_rate: 20
  per_tunnel_burst: 40
```

Verify with a short burst and the metrics endpoint:

```sh
for i in $(seq 1 12); do
  curl -s -o /dev/null -w '%{http_code}\n' https://tunnel.example.com/ollama/api/tags
done
curl -s http://127.0.0.1:9090/metrics | grep rayltunnel_blocked_total
```

Because the global bucket is keyed by public IP, the reverse proxy must overwrite `X-Forwarded-For` as described earlier — otherwise every client shares a single bucket.

## Other security controls

- **Client authentication.** Generate a hash with `./tunnelserver -hash 'my-secret-token'` and place it in `token_hashes`. Hashes have the form `sha256:<salt>:<digest>`; verification is constant-time and raw tokens are never logged. Several hashes may be listed to support multiple clients.
- **SSRF protection.** Route targets registered by clients must be loopback (`127.0.0.0/8`, `::1`, `localhost`). Only set `allow_non_loopback_targets: true` if the client machine is fully trusted.
- **Admin API isolation.** `admin_listen` must bind to a loopback address; the validator rejects `:9090`, `0.0.0.0:9090` and other public binds. The admin Bearer token is separate from client tokens.
- **Body limits.** Requests above `limits.max_request_body_bytes` (default 32 MiB) return `413` instead of being silently truncated. Responses above `limits.max_response_body_bytes` (default 64 MiB) abort the stream and are recorded as a failure, never as a successful `200`.
- **Stream limits.** `limits.max_streams` (default 32) caps concurrent streams per session. WebSocket frames are size-limited before being buffered, and an idle stream is closed after `stream_idle_timeout` (default 120s); `ping_interval` / `pong_wait` detect dead connections.
- **Header hygiene.** Hop-by-hop headers, `Host` and caller-supplied `X-Forwarded-*` values are stripped or overwritten before forwarding. `X-Forwarded-Proto` is honoured only from a trusted proxy; otherwise it is derived from `base_url`.
- **Origin check.** WebSocket upgrades with an `Origin` header are accepted only when the origin matches `allowed_origins`; a missing `Origin` (normal for CLI clients) is allowed.
- **Observability.** The `/metrics` endpoint exposes `rayltunnel_tunnels_active`, `rayltunnel_ws_connections_total`, `rayltunnel_requests_total`, `rayltunnel_request_duration_seconds`, `rayltunnel_request_bytes_total`, `rayltunnel_response_bytes_total`, `rayltunnel_blocked_total` and `rayltunnel_stream_errors_total`.

## Status and admin API

On the public listener, a client may read only its own status:
`GET /api/tunnels/{id}/status` with its Bearer token.

On the loopback-only admin listener (the config validator rejects non-loopback `admin_listen`, including `:9090` and `0.0.0.0:9090`), the admin Bearer token grants:

- `GET /api/status` — version, uptime, tunnel and request counts
- `GET /api/tunnels` — list sessions and routes
- `DELETE /api/tunnels/{id}` — close a session
- `GET /metrics` — Prometheus exposition

## Errors

No route → 404, ACL deny → 403, rate limit → 429 + `Retry-After`, stream/session failure → 502, timeout → 504.

## Docker

```sh
docker build -t tunnelserver .
docker run --rm -p 8080:8080 -p 127.0.0.1:9090:9090 \
  -e RAYLTUNNEL_TOKEN_HASHES='sha256:...' \
  -e RAYLTUNNEL_ADMIN_TOKEN_HASH='sha256:...' tunnelserver
```

## Contributors

- [Rayel](https://github.com/rialsoft) — author and maintainer.
