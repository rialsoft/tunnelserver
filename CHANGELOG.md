# Changelog

All notable changes to this project are documented in this file. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.0] - 2026-12-13

### Added

- MIT license and a contribution guide for external contributors.
- `ARCHITECTURE.md` and a tracked `ROADMAP.md`, replacing the ignored local
  planning documents as the public design reference.
- A changelog in the format consumed by the release workflow.
- Mux helpers and regression tests covering metrics exposure on both listeners.

### Changed

- `/metrics` is served only by the loopback admin listener. It is no longer
  reachable from the public listener, where it exposed session IDs, route
  prefixes and traffic volume. The end-to-end readiness probe and assertions
  were updated accordingly.
- Go module version aligned to `go 1.23.0`.
