# tunnelserver

Server for AITunnel: authenticated WebSocket sessions that multiplex public HTTP requests to a client-side local service (Ollama, a dev server, etc.).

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

Environment overrides: `AITUNNEL_LISTEN`, `AITUNNEL_ADMIN_LISTEN`, `AITUNNEL_ADMIN_TOKEN_HASH`, `AITUNNEL_TOKEN_HASHES` (comma-separated), `AITUNNEL_BASE_URL`, `AITUNNEL_ALLOW_NON_LOOPBACK`.

Defaults: public `:8080`, admin `127.0.0.1:9090`, 32 MiB request / 64 MiB response bodies, 32 concurrent streams, 30s ping / 60s pong wait / 120s stream idle timeout.

## Client

```sh
tunnelclient \
  --server ws://tunnel.example.com/_aitunnel/connect \
  --token my-secret-token \
  --route /ollama=http://127.0.0.1:11434
```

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
  -e AITUNNEL_TOKEN_HASHES='sha256:...' \
  -e AITUNNEL_ADMIN_TOKEN_HASH='sha256:...' tunnelserver
```

## Contributors

- [Rayel](https://github.com/rialsoft) — author and maintainer.
