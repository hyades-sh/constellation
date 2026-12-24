# Step 2: connect to Kubernetes and list the nodes

Status: **done, 21 Dec 2026.** Works on agx15; `go vet ./...` and `go test ./...` clean on the Mac.
`--hub`/`--token` stay required with `--dry-run` (user: not important).

Goal: the CLI connects to a real cluster (context `agx15` first) and reports what the agent will
later need for "free space node by node": per node allocatable CPU/memory/GPU, architecture, what
running pods already request, and the Pending pods. Shown by `join --dry-run` (and `init --dry-run`).
Code that the agent will reuse goes to `internal/measure`.

## Plan
- [x] Add dependency `k8s.io/client-go` (+ `k8s.io/api`, `k8s.io/apimachinery`), latest release
      (on the Mac: `go get k8s.io/client-go@latest && go mod tidy`)
- [x] Global flag `--context` (kubeconfig context; default: the kubeconfig's current context)
- [x] `internal/kube`: build a client from `--kubeconfig` + `--context` (clientcmd, same rules as kubectl)
- [x] `internal/measure`: one call that reads the cluster once:
  - nodes: name, ready, schedulable (cordon/NoSchedule taints), `kubernetes.io/arch`,
    allocatable CPU (millicores), memory (bytes), GPUs (`nvidia.com/gpu`)
  - pods not finished (not Succeeded/Failed): sum of their **requests** per node
    (containers + the largest init container, as the scheduler counts)
  - free per node = allocatable − requested
  - Pending pods that are not scheduled (count, and the scheduler's reason if any)
- [x] Pure helper `fits(node free, pod request) → how many pods fit on each node` (node by node,
      never summed across nodes). Unit-tested; no Kubernetes involved.
- [x] `join --dry-run` / `init --dry-run`: print server, Kubernetes version, a node table
      (name, arch, ready, CPU free/allocatable, memory free/allocatable, GPU) and Pending pods
- [x] Errors: unreachable cluster, unknown context, missing permission to list nodes/pods → clear message
- [x] Read-only: nothing is created or changed in the cluster

## How it is verified (on the user's Mac, real cluster)
1. `go mod tidy && go vet ./... && go test ./...`
2. `go run ./cmd/constellation join --context agx15 --name agx15 --hub https://example.com --token x --dry-run`
3. Compare with `kubectl --context agx15 describe nodes` ("Allocatable" and "Allocated resources")

## Not in this step
Installing anything, the hub, the agent, Headscale, queue metrics, latency, startup times.

## Review (so far)
- `internal/measure` (pure): Resources, Node, Snapshot, `Snapshot.Fits(req)` node by node, also
  limited by the node's allocatable pod count. Unit tests pass (Go 1.24, Claude's workspace).
- `internal/kube`: Connect (kubectl rules, `--kubeconfig`, `--context`, 15 s timeout) and Snapshot
  (server version, nodes, unfinished pods; requests counted like the scheduler: containers +
  sidecars vs. init peak, plus overhead). Compiles on the Mac (Go 1.26).
- CLI: `--kubeconfig` now defaults to kubectl's rules (handles a `$KUBECONFIG` list); new `--context`;
  `init`/`join --dry-run` print the cluster table before the plan. Tests only cover cases that stop
  before contacting a cluster (no fake clusters, tasks/lessons.md).
- Pod-level resources (`spec.resources`, newer Kubernetes) are not counted yet.

## Run on agx15 (21 Dec 2026)
Needs the SSH tunnel first: `./tunnel.sh` (copied from ArcherGraph `lab/jetson/tunnel.sh`; context
agx15 points at https://localhost:16443). Kubernetes v1.29.15, 4 nodes, all arm64, ready,
schedulable, 1 GPU each, 0 Pending pods:

| node | CPU free/alloc | memory free/alloc | GPU | pods |
|---|---|---|---|---|
| agx12 | 11.9/12.0 | 29.8/29.9 Gi | 1/1 | 4/110 |
| agx13 | 11.9/12.0 | 29.7/29.8 Gi | 1/1 | 4/110 |
| agx15 | 9.0/12.0 | 32.9/61.2 Gi | 1/1 | 12/110 |
| agx2 | 7.6/8.0 | 14.1/14.5 Gi | 1/1 | 5/110 |

Checked against `kubectl describe node agx15` ("Allocated resources"): requests cpu 2960m and
memory 28994Mi (28.3 Gi) → 12.0 − 2.96 = 9.0 cores and 61.2 − 28.3 = 32.9 Gi free. Matches.
Without the tunnel the error is clear: `cannot reach the cluster of context "agx15" at https://localhost:16443`.
