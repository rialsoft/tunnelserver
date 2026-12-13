# Changelog

All notable changes to this project are documented in this file. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-13

### Added

- Frozen `rayltunnel.1` wire protocol with golden-vector contract tests shared
  with `tunnelclient`.
- Authenticated WebSocket sessions with per-request stream multiplexing.
- Public HTTP/SSE ingress with longest-prefix route matching, ACL, rate
  limiting, loopback-only target enforcement and header sanitization.
- Prometheus metrics on a private registry and a JSON status/admin API on a
  loopback-only listener with a separate admin token.
- CI (`gofmt`, `go vet`, `go test -race`), a cross-repository end-to-end test
  and a five-platform release workflow with SHA-256 checksums.

### Changed

- `/metrics` is served only by the admin listener; it is no longer reachable
  from the public listener.
