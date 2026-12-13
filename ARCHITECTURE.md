# RaylTunnel Architecture

RaylTunnel exposes a local HTTP service to the public internet through an
authenticated, multiplexed WebSocket tunnel. It is split into two Go modules:

- `github.com/rialsoft/tunnelserver` — public ingress and tunnel registry.
- `github.com/rialsoft/tunnelclient` — local agent that forwards to a loopback
  target.

TLS is not handled by either process. A reverse proxy terminates TLS in front
of the public listener and must overwrite `X-Forwarded-For` with the real
client IP.

## Process model

The server runs two HTTP listeners:

| Listener | Default | Purpose |
|---|---|---|
| public | `:8080` | WebSocket control endpoint, public ingress, limited client status |
| admin | `127.0.0.1:9090` | Admin API and `/metrics`; loopback-only, separate Bearer token |

The admin bind address is validated at startup: public addresses such as
`:9090` or `0.0.0.0:9090` are rejected. `/metrics` is intentionally absent from
the public listener because it exposes session IDs, route prefixes and traffic
volume.

## Wire protocol v1

Control frames are JSON text messages with a mandatory `v: 1`. The subprotocol
is `rayltunnel.1` and the control path is `/_rayltunnel/connect`.

| Type | Direction | Purpose |
|---|---|---|
| `register` | client -> server | declare routes |
| `registered` | server -> client | session ID, routes, base URL |
| `request` | server -> client | public request metadata |
| `response_start` | client -> server | status and headers |
| `stream_error` | client -> server | abort one stream |
| `error` | both | fatal control error with `code` |
| `close` | both | graceful shutdown |

Bodies travel as binary frames `[uint64 id big-endian][chunk]`. An empty chunk
is EOF for that ID. Chunks from different IDs may interleave; both sides
demultiplex by ID. Limits: control frames 1 MiB, chunks 256 KiB.

`internal/protocol/protocol.go`, `protocol_test.go` and
`testdata/contract.json` must be byte-for-byte identical in both repositories.
v1 is frozen; any contract change requires paired commits and updated golden
vectors.

## Server components

| Package | Responsibility |
|---|---|
| `internal/config` | YAML/env configuration and validation |
| `internal/auth` | `sha256:<salt>:<digest>` token hashes, constant-time verify |
| `internal/acl` | CIDR whitelist/blacklist and trusted `X-Forwarded-For` handling |
| `internal/ratelimit` | token buckets per IP and per (session, route) |
| `internal/tunnel` | session registry, route matching, WebSocket pump and stream demux |
| `internal/proxy` | public HTTP/SSE ingress, header sanitization, error mapping |
| `internal/metrics` | Prometheus collectors on a private registry |
| `internal/server` | status and admin JSON API |
| `cmd/tunnelserver` | listener wiring, signal handling, graceful shutdown |

## Client components

| Package | Responsibility |
|---|---|
| `internal/config` | flags, YAML and `RAYLTUNNEL_*` env precedence |
| `internal/client/session.go` | dial, auth, register, heartbeat, reconnect backoff (1s-60s, +/-20%) |
| `internal/client/multiplexer.go` | per-request demux and single writer |
| `internal/client/forwarder.go` | HTTP/SSE forwarding to the loopback target |
| `internal/cli` | `connect`/`status`; state in `~/.rayltunnel/session.json` (0600, no token) |
| `cmd/tunnelclient` | entrypoint |

## Request lifecycle

1. The client dials `/_rayltunnel/connect` with `Authorization: Bearer <token>`
   and negotiates `rayltunnel.1`. Only a hash is stored server-side.
2. The client sends `register` with its routes. Routes must be loopback by
   default (SSRF protection); `/` and trailing-slash prefixes are rejected.
3. The server assigns a session ID, replies `registered`, and keeps the session
   in an in-memory registry. Matching uses longest-prefix routing.
4. A public request is checked against ACL and rate limits, then sent to the
   owning session as `request` plus body chunks.
5. The client forwards to the target, strips the route prefix when configured,
   and streams back `response_start` plus body chunks until EOF.
6. Errors are mapped by sentinel (`errors.Is`), not by peer-supplied text: no
   route -> 404, ACL deny -> 403, rate limit -> 429, offline session -> 502,
   timeout -> 504.
7. On disconnect the route stays registered briefly so in-flight requests get
   502 rather than 404.

## Security model

- Tokens exist in plaintext only during the client handshake. They are never
  logged, returned in errors, or written to the client state file.
- The admin listener is loopback-only and uses a separate token.
- Targets must be loopback unless `allow_non_loopback_targets` is enabled.
- Hop-by-hop headers are dropped, `Host` is rewritten, `X-Forwarded-For` is
  overwritten, and `X-Rayltunnel-Session` identifies the tunnel.
- Body and stream limits are enforced on both sides.

## Testing

```bash
make fmt && make vet && make test

# Cross-repository end-to-end test
cd tunnelserver
RAYLTUNNEL_CLIENT_DIR=../tunnelclient go test ./integration -v -timeout 180s
```

CI runs the same checks with `-race` and a 120-second timeout. See `ROADMAP.md`
for planned work and `CONTRIBUTING.md` for the contribution rules.
