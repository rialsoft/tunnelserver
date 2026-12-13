# Contributing to RaylTunnel

Thanks for helping improve RaylTunnel. This repository is part of a pair:
[`tunnelserver`](https://github.com/rialsoft/tunnelserver) and
[`tunnelclient`](https://github.com/rialsoft/tunnelclient). Both are Go 1.23
modules and share a frozen wire protocol.

## Branches and commits

- Work on `main`. There are no long-lived feature branches in this project.
- Commit as `Rayel <rialsoft@gmail.com>` (already configured in the repository).
- Use conventional prefixes such as `feat:`, `fix:`, `docs:`, `test:`,
  `refactor:` and `chore:`, and keep each commit focused on one change.
- Do not push until the full verification matrix below passes.

## Before every commit

```bash
make fmt      # gofmt -w .
make vet      # go vet ./...
make test     # go test ./... -race
```

`gofmt -l .` must print nothing. CI runs the same checks with a 120-second
test timeout.

## The frozen protocol (paired commits)

These three files must be byte-for-byte identical in both repositories:

```
internal/protocol/protocol.go
internal/protocol/protocol_test.go
internal/protocol/testdata/contract.json
```

`rayltunnel.1` is frozen. Any change to the contract must be applied to both
repositories in paired commits and accompanied by an update to the golden
vectors. Verify locally from the workspace root:

```bash
cmp tunnelserver/internal/protocol/protocol.go tunnelclient/internal/protocol/protocol.go
cmp tunnelserver/internal/protocol/protocol_test.go tunnelclient/internal/protocol/protocol_test.go
cmp tunnelserver/internal/protocol/testdata/contract.json tunnelclient/internal/protocol/testdata/contract.json
```

## End-to-end tests

The cross-repository test lives in `tunnelserver/integration`. With both
checkouts side by side, run:

```bash
cd tunnelserver
RAYLTUNNEL_CLIENT_DIR=../tunnelclient go test ./integration -v -timeout 180s
```

CI checks out the client repository automatically for this job.

## Security rules

- Never commit a raw token. Server configuration stores only
  `sha256:<salt>:<digest>` hashes; the client prefers `RAYLTUNNEL_TOKEN`.
- Tokens must never appear in logs, error messages, or the client state file
  (`~/.rayltunnel/session.json`, mode `0600`).
- TLS is terminated by an external reverse proxy. The proxy must overwrite
  `X-Forwarded-For`, not append to it.
- Keep the RaylTunnel naming: `RAYLTUNNEL_*`, `rayltunnel_*`, `rayltunnel.1`,
  `/_rayltunnel/connect`, `X-Rayltunnel-Session` and `~/.rayltunnel`. Do not
  introduce strings from the project's former name into tracked files.
- The admin listener must stay loopback-only and uses a separate Bearer token.

## Documentation

`ARCHITECTURE.md` summarizes the design and `ROADMAP.md` tracks planned work.
The older `docs/superpowers/plans/` files are intentionally ignored; do not
rely on them as shipped documentation.
