# CLAUDE.md — Constellation

## Workflow

### 1. Step by step, plan first
- Work in small, agreed steps. For each step: write the plan to `tasks/todo.md` (checkable items),
  **check in with the user, wait for the go-ahead**, then implement. Never start the next step on your own.
- Use plan mode for any non-trivial task (3+ steps or an architectural choice).
- If something goes sideways, STOP and re-plan; don't keep pushing.

### 2. Subagents only when they help
- Use a subagent for a wide search or a self-contained investigation that would flood the context.
- Don't spawn them by default; most steps here are small enough to do directly.

### 3. Self-improvement loop
- After any correction from the user: add the pattern to `tasks/lessons.md` as a rule for yourself.
- Read `tasks/lessons.md` at the start of a session.

### 4. Verification before done
- Never mark a task complete without proving it works: `go vet ./...`, `go test ./...`, and for
  behaviour a test or a run that shows it.
- **Kubernetes code is tested on the user's real clusters, not on fake clientsets or simulated
  clusters.** Unit tests are only for pure calculations that do not touch Kubernetes.
- Ask yourself: "Would a staff engineer approve this?"

### 5. Bugs
- A bug inside the current step (failing test, error, log): find the root cause and fix it without
  asking. No temporary fixes.
- Anything outside the current step, or a fix that changes a design decision below: stop and ask.

### 6. No over-engineering
- Build only what the current step needs. No abstractions, interfaces, plugins or options for
  futures nobody asked for; a little repetition is better than a premature abstraction.
- Configuration only for the knobs named in this file (round length, margins, penalties, timeouts).
- Standard library first. **Ask before adding any dependency** beyond `github.com/spf13/cobra` (CLI),
  `k8s.io/client-go`, `github.com/redis/go-redis/v9`, `google.golang.org/grpc` (and their own deps).
- For non-trivial changes, pause once and ask: is there a simpler way? Skip this for obvious fixes.

### 7. Ground rules
- Talk to the user in **Turkish**; code, comments, commit messages and repo docs in **English**.
- The **decisions below are settled**. Don't redesign them; if one looks wrong or blocks you, stop and explain.
- **Don't invent numbers** (capacities, latencies, results). Unknown → a parameter, or say it is unknown.
- Never modify anything in meridiana or ArcherGraph (read-only references).
- The paper and its experiments were removed (owner, 24 Dec 2026); they start anew later. Never commit data archives, model
  outputs of experiments or secrets. Exception: exported ARCHES bundles in `bundles/` are committed
  (the agent needs them at run time).

## Task management
1. **Plan first:** plan in `tasks/todo.md` with checkable items.
2. **Verify plan:** check in before implementing.
3. **Track progress:** tick items as you go.
4. **Explain changes:** short high-level summary at each step.
5. **Document results:** add a review section to `tasks/todo.md`.
6. **Capture lessons:** update `tasks/lessons.md` after corrections.

---

## Project: Constellation

Multi-cluster system for **queue consumers** (Redis Streams first; Kafka later) on **N**
heterogeneous Kubernetes clusters (cloud, edge, own servers). Many applications take work from
queues; each has a per-message latency target (SLO). When a cluster cannot open enough capacity in
time (nodes full / pods Pending, slow node provisioning, quota), part of the work goes to other
clusters. Each round: **how much of each application's work, when, to which clusters, so every SLO
holds with the least total resource.** Out of scope: HTTP services, stateful consumers.

For each (application, cluster): `finish time = network latency + (startup time if no ready pod) +
queue wait + processing time`. "Scale locally", "route to ready remote consumers" and "deploy
remotely, then route" all come from this one computation. Design notes: claude.ai project "Constellation".

Builds on **ARCHES** (single cluster: replicas 1–8 and read batch 1/5/10/20 every 5 s; PPO and
decision-tree experts chosen by a learned selector; capacity floor from a measured table). Python
reference, read-only: `/Users/kcb/PycharmProjects/meridiana/packages/arches` (v0.3.0).

### Components (Go unless noted)
| Component | Where | Job |
|---|---|---|
| CLI `constellation` | user's machine | `init`, `join`, `leave`, `clusters`, `apps` |
| Hub | one member cluster | agent reports → flow table + deploy list every round |
| Forecaster (Python) | next to the hub | TimesFM 2.5 P90 × per-app rolling factor; fallback gradient boosting × factor |
| Agent | every cluster | measures, reports, runs ARCHES (Go port) and the router, deploys remote consumers, receives remote work |
| Constellation Redis | every cluster | queue for work arriving from other clusters |
| Headscale + Tailscale | hub / agent sidecar | network between clusters (not written by us) |

### Settled decisions
**Hub**
- Output: flow table `app × source cluster × target cluster → msg/s` + deploy list. Pod counts are chosen by each cluster's ARCHES, not the hub.
- Need = forecast P90 + backlog / 60 s. Target feasible if latency + processing + margin ≤ SLO (load ≤ 90% of capacity); without a ready consumer only if the need comes after its startup time.
- Cost = extra resource + small cross-cluster traffic penalty + change penalty (hysteresis).
- Resource = **dominant share**: per pod `max(cpu_req / cluster total CPU, mem_req / cluster total memory)` (total, not free).
- Constraints: needs met (report what's unmet); free space never exceeded; apps share free space; **a message moves at most once**.
- First version (24 Dec 2026): only what the home cluster cannot do, now or with more workers, leaves. The forecast (P90 × factor > home capacity) never moves work, it only makes the target keep one worker ready. First run on two real clusters (24 Dec 2026, one overflow that it sees): late messages 22% → 1%, same as with one worker always ready.
- Solver: **greedy** (shortest SLO first, cheapest feasible target first). MILP only offline.
- Round length is a **parameter**. No bandits. Hub down → clusters run alone (routers keep the last table for a while, then go local).

**Router** (inside the agent, beside the path)
- Joins the app's own consumer group; pulls only its share, rate-limited (token bucket). Producer and consumers unchanged.
- Sends batches over gRPC to the **target cluster's agent**, which writes into that cluster's Constellation Redis. Redis is never exposed across clusters.
- XACK + XDEL locally **only after** the remote agent confirms; on failure no ack (pending → reclaimed by local consumers via XAUTOCLAIM). At-least-once; carry a message id.
- Adds field `t0` (first enqueue time); SLO and oldest age at the target use `t0`. Never forwards a message that has `t0`.
- Counts forwarded messages: ARCHES gets **incoming − forwarded** (15 000 in, 4 000 forwarded → 11 000).

**Agent**
- Measures: ARCHES queue metrics; free space **node by node** (a pod must fit on one node); Pending pods; startup time per app/cluster (creation → Ready, image present or not); latency to other clusters over Headscale; capacity table (busy time / acked messages).
- `max_pods = 8` is the models' limit, not the cluster's.
- An application goes to other clusters only with `spec.remote` in its Consumer, and only where the agent has `INSTALL_APPS=true` (`internal/cli/install.go`). No Secrets, ConfigMaps or volumes until mTLS (owner, 24 Dec 2026).
- Remote consumer from the app's template via the agent's own Kubernetes API. Removal: stop routing → drain → scale to zero (kept warm a while) → delete.
- New apps start without a capacity table. ARCHES learns from stable, saturated intervals.
- **Recommended count** (owner, 23 Dec 2026): the node-aware plan (`status.nextWorker.plan`) if it meets the required rate on measured layouts, else ARCHES (larger of expert and floor). Applied by the agent only with `spec.mode: Auto`; Observe is the default.
- Only the **online floor** (`internal/arches/online.go`, learns while running) is used. The paper's fixed-table floor (`controller.go`) stays for the parity tests only (owner, 23 Dec 2026).
- **ARCHES in Go**: decision part only (features, load context, selector, floor, PPO MLP + tree inference by hand; models exported from Python to JSON). Parity test against the Python package: same pods, batch, expert.

**Setup**
- `constellation init` (hub cluster): namespace, hub, forecaster (optional), CA for mTLS. Uses an existing Headscale server (`--headscale <url>`, `HEADSCALE_KEY`), does not install one.
- `constellation token --name <c> --out <file>` (hub cluster): signs the certificate of one cluster. The file holds it with the Headscale key and the hub's address. The hub never gets the CA key.
- `constellation join --token-file <file>`: agent with a userspace Tailscale sidecar (no rights on the node), Redis, roles, CRD. Works behind NAT. `constellation leave` finishes foreign work and undoes it.
- `constellation clusters` / `apps` (hub cluster): what the hub knows, read from its status port through the API server (`internal/hub/status.go`).
- `ConstellationApp` CR (`constellation.io/v1alpha1`) in the app's home cluster: queue (type, connection, secretRef, stream, group), consumer `deploymentRef`, `sloMs`, `ordering: none|perKey`, `placement.allowedClusters`, `placement.maxRemoteShare`. Clusters whose architecture the image lacks are excluded.

**Messages:** unordered, at-least-once by default; `perKey` (later) moves whole key groups.

### Repository
```
CLAUDE.md
go.mod                  module github.com/kemalcanbora/constellation (Go 1.26)
cmd/constellation/      CLI entry point
internal/cli/           CLI commands (cobra), one file per command
internal/kube/          connect like kubectl (--kubeconfig, --context), read nodes/pods (read-only)
internal/capacity/      CPU-frequency, Redis queue and online CPU budget forecasts
internal/measure/       capacity model: nodes, free space, "how many pods fit" (node by node)
internal/hub/           decides which work goes to which cluster (decide.go is pure), load history and forecast factor (forecast.go), gRPC server (hub.proto)
forecaster/             Python service with TimesFM 2.5 for the hub (serve.py, Dockerfile)
internal/transfer/      moves messages to another cluster: sender (router), receiver, gRPC (transfer.proto)
internal/arches/        ARCHES decision part in Go; parity tests against the Python package (testdata/)
bundles/<name>/         exported model bundles (bundle.json: PPO + tree only), loaded by internal/arches
tools/model/arches_export/    Python: export.py (bundle from ppo.zip + tree; only when we retrain)
examples/testapp/       end-to-end test with two real clusters (joined.sh, hub.py) and its application; not part of Constellation
tunnel.sh               SSH tunnels to agx15 (kubectl localhost:16443, registry localhost:30500)
tasks/                  todo.md, done_*.md (finished steps), lessons.md; ARCHES.md, CAPACITY.md, BACKLOG.md (design notes)
```
Proposed layout (agree before creating): `cmd/{constellation,hub,agent}`, `api/v1alpha1`, `proto/`,
`internal/{arches,hub,agent,router,measure}`, `deploy/`.

### Build
Go, `CGO_ENABLED=0`, images for **linux/amd64 and linux/arm64** (edge: Jetson, Raspberry Pi), small static binaries.
