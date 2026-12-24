# Step 1: CLI skeleton

Status: **done, 20 Dec 2026** (waiting for the user's review).

Goal: `constellation` with the five commands and their flags, parsed and checked. No real work yet
(hub and agent do not exist): each command validates its input and says what it would do.

## Decisions
- [x] Module path `github.com/kemalcanbora/constellation`
- [x] Keep cobra (the user added it); listed as an allowed dependency in CLAUDE.md

## Plan
- [x] Move the entry point: `main.go` → `cmd/constellation/main.go`
- [x] Command code in `internal/cli/` (root, init, join, leave, status), replacing `cmd/root.go` and `cmd/methods.go`
- [x] Root command `constellation`; errors go to stderr once, exit code 1; usage only for unknown flags/commands
- [x] `init`: `--name` (required), `--headscale <url>` (optional, https), `--token-ttl` (default 24h, > 0), `--dry-run`
- [x] `join`: `--hub <https url>`, `--token`, `--name` (all required), `--dry-run`
- [x] `leave`: `--name` (required), `--dry-run`
- [x] `clusters`, `apps`: no flags; fail with "needs a running hub"
- [x] Without `--dry-run` a command prints its plan and fails with "not implemented yet"
- [x] Global flag `--kubeconfig` (default: `$KUBECONFIG`, then `~/.kube/config`), only stored for later steps
- [x] Cluster names: DNS-1123 label (≤ 63 lowercase letters, digits, '-'), since they end up in object names
- [x] Tests: `internal/cli/cli_test.go` (17 command cases, error wrapping, default kubeconfig)
- [x] `gofmt`, `go vet ./...`, `go test ./...`, `go build` for linux/amd64, linux/arm64, darwin/arm64

## Review
- Built and tested with Go 1.24 in the cloud workspace (Go 1.26 toolchain not downloadable there);
  no Go 1.25+ features are used. Run `go test ./...` once locally with Go 1.26.
- The join token is accepted but never printed.
- Not in this step: talking to Kubernetes, installing anything, the hub, the agent, tokens and certificates.
