# Now

- [x] Try `constellation clusters` and `constellation apps` on real clusters (verified 25 Dec 2026 on `k3s-pc` + `agx15`
      over Headscale `lupiso.com`, 71 ms RTT, including live multi-cluster GPU overflow: `k3s-pc` `ubuntu` Jetson 1 GPU
      at 2/s -> `agx15` auto-installed and auto-scaled to all 4 Jetson GPUs doing 7/s of 8/s capacity).
- [x] Test whether capacity calculation works on GPU on real clusters (verified on `agx15` with Xavier `gv11b` + Orin `ga10b`).
      - [x] Detected GPU model per node (`internal/kube/worker_fit.go` `nvidia.com/gpu.product` label + `limits.nvidia.com/gpu`
            support; `internal/cli/agent_profile.go` Jetson `/sys/devices/gpu.0/uevent` on JetPack 5 and
            `/sys/devices/platform/gpu.0/uevent` on JetPack 6).
      - [x] Added per-GPU-model learner and forecaster (`internal/capacity/gpu.go` `GPUFleet`).
      - [x] Wired GPU forecasts into `internal/cli/agent.go` and `internal/cli/next_worker.go` (persisted in
            `profileHistory.gpuRates` / `gpuDirect`, no `dedicatedDeployment` required).
      - [x] Added unit tests (`TestGPUFleetLearnAndForecast`, `TestPlanNextWorkerGPU`, `TestGPUModelFrom`) and verified
            with `go vet ./...` and `go test ./...`.
      - [x] Real cluster run on `agx15` (25 Dec 2026, PyTorch FP16 CUDA matmul worker, 1 -> 2 -> 3 GPUs):
            1 GPU (`agx2` `gv11b`): measured 0.588 msg/s (actual 0.600);
            2 GPUs (`agx2` + `agx13` `ga10b`): measured 2.222 msg/s -> inferred `ga10b` = 1.633 msg/s -> forecast 3 GPUs (`+agx15`) = 3.855 msg/s;
            3 GPUs (`agx2` + `agx13` + `agx15`): actual 3.710–3.801 msg/s (~1.4–3.9% forecast error).
- [x] Rate measurement: compute capacity from the intervals between job completions instead of a fixed 5 s window. Keep the
      5 s value as well, since it is an input to the ARCHES model.
      - [x] Added pure completion-interval rate estimator (`internal/capacity/rate.go`): tracks `(dt, dAck)` between
            consecutive busy completion ticks (including 0-ACK ticks in `dt`), computes rate `sum(dAck)/sum(dt)` and
            relative standard error from interval variation, accepts the rate once relative error is below `margin` (10%,
            at least 3 intervals), and detects a real slowdown only when the drop exceeds the error.
      - [x] Added unit tests (`internal/capacity/rate_test.go`) and ARCHES online test (`TestOnlineIntervalCapacity`).
      - [x] Wired into `internal/cli/agent.go` (`rateTracker` on every 1 s busy tick) and `internal/arches/online.go`
            (`Metrics.CapacityMsgS`), keeping the 5 s `CompletedMsgS` unchanged as the ARCHES model input.
      - [x] Verified with `go vet ./...` and `go test ./...` (all packages pass).

# Later

- [x] Redis with a password (and TLS): added `spec.queue.secretRef` (`password`, optional `username`, optional `ca.crt`)
      and `spec.queue.tls` to CRD, agent, profiler, and router, plus namespace-scoped `secrets: [get]` RBAC.
      Verified with unit tests (`TestRedisOptions`) and on `k3s-pc` with `--requirepass` Redis + Secret (25 Dec 2026).
- [x] Applications that use Secrets or ConfigMaps can go to other clusters (verified 25 Dec 2026 on `k3s-pc` -> `agx15`
      over Headscale: `envFrom` ConfigMap, `secretKeyRef` env var, and Secret volume mount all copied over mTLS with
      app-prefixed names and deleted cleanly on `constellation leave`).
- [x] Several applications at once, and a third cluster (verified 25 Dec 2026 with `k3s-pc` + `agx15` + Mac `kind`
      `cluster-3` over Headscale, running `urgent` `slo: 2s` and `batch` `slo: 20s` concurrently: Hub routed both to
      the lower-latency/cheaper `agx15`, scaling `batch` to 4 workers and `urgent` to 1 worker without interference).
- [x] A volume for constellation-redis that outlives its pod (`constellation join` auto-detects default StorageClass or
      uses `--storage-class` / `--storage-size`, falls back to `emptyDir` when none exists; `leave` deletes the PVC.
      Verified on `k3s-pc` `local-path` 25 Dec 2026: stream entry survived `constellation-redis` pod deletion).
- [x] RabbitMQ broker support (management observation, AMQP/gRPC transfer over mTLS, cgroup CPU profiling) and Redis
      sender zero-rate token reset (`internal/transfer/sender.go`). Verified end-to-end over Headscale (`k3s-pc` <-> `agx15`,
      69–70 ms RTT, 0 missing / 0 duplicates across 43,200+ messages; warm RabbitMQ with `--round=5s` achieved 0.00% late,
      1556 ms p95; 26 Dec 2026).
- [x] Graceful scale-down (`internal/kube/scale.go` `ScaleDown`, `internal/cli/scale.go`), configurable `START_LIMIT`
      (propagated to scaler undo, remote installer, and hub staleness), and SLO-aware backlog drain window
      (`max(60s, 0.9*SLO)` in `internal/hub/decide.go` and `internal/cli/agent.go`). Verified with `go vet ./...`,
      `go test -count=1 ./...`, and live 20 s job tests on `k3s-pc` (26 Dec 2026: idle pod deleted mid-job while busy pod
      protected with `pod-deletion-cost=100`; scale-down deferred while all pods busy; 0 interrupted jobs).
- [x] Embedded read-only Web UI (`internal/hub/ui/index.html`) + `constellation ui` (`internal/cli/ui.go`) + real kernel
      hardware telemetry (`internal/cli/node_load.go`: `/proc/stat`, `/proc/meminfo`, Jetson `/sys/devices/**/gpu.0/load`,
      and `nvidia-smi` for desktop/datacenter GPUs; `deploy/Dockerfile` on `gcr.io/distroless/base-debian12:nonroot`).
      Verified live on `k3s-pc` (RTX 4070) -> `agx15` (`agx2`/`agx13`/`agx15` Jetsons) over Headscale + mTLS with real
      PyTorch CUDA FP16 matmul overflow (27 Dec 2026: 10.4 jobs/s in, RTX 4070 84–100% live GPU load at 7.35/s cap,
      3.67/s routed over 69 ms RTT to `agx15` Jetsons at up to 100% live GPU load).
- [x] Rolling 5 s background sampler for GPU live load in `node_load.go` (500 ms ticks, 10-sample ring buffer),
      `--gpu-runtime-class` on `join`, required `nodeAffinity` evaluation in `internal/kube/worker_fit.go`,
      `--round=5s` hub default, `.github/workflows/release.yml` (multi-arch GHCR + CLI binaries), `examples/quickstart/`,
      and invite-only CLI signup (`constellation signup`, `internal/managed/portal.go`, `resend.go`) with 6-digit Resend
      email OTP verification, welcome/owner emails, and IP rate limiting.
- [x] Managed vs self-hosted Headscale onboarding (`internal/headscale` v1 REST API + multi-tenant ACL policy manager;
      `internal/managed` control plane server, SHA-256 hashed token store, and HTTP client; `constellation control serve`
      & `constellation control tenant create/list/delete`; `--managed` + `CONSTELLATION_TOKEN` and `--headscale` +
      `HEADSCALE_API_KEY` + `--tenant` + `--no-acl` across `init`, `token`, `join`, and automatic node cleanup on `leave`).
      Verified live on `lupiso.com` (Headscale v0.29.9 `policy.mode: database` + `constellation-control` behind nginx with
      `/v1/admin/*` returning 404) + `k3s-pc` (27 Dec 2026: `init --managed` -> `token` -> `join` -> `clusters` -> cross-tenant
      IP guard `deleted: 0` -> `leave --hub` auto-deleted both hub `100.64.0.1` and agent `100.64.0.2` from Headscale).
- [ ] Optional mirror flags for Tailscale/Redis images and 5 s default hub round.
- [x] Removed legacy 8-pod and `{1, 5, 10, 20}` batch-size ceilings: `arches.Options.MaxPods` and dynamic batch row in
      `internal/arches/{controller,online,capacity,checkpoint}.go`, removed `bundle.MaxPods` caps in `agent.go` and
      `install.go`, allowed any `batchSize >= 1` in `deploy/consumer-crd.yaml` and `observe.go`. Verified with
      `TestOnlineArbitraryMaxPodsAndBatchSize` (scaling to 13+ pods with `batchSize: 4` and checkpoint/restore),
      `go vet ./... && go test -count=1 ./...` (10/10 packages), and live `k3s-pc` run (`batchSize: 4`, `maxReplicas: 12`,
      PBKDF2-SHA256 workload: scaled `6 -> 11 -> 12` ready pods at 180/s, learned 6 pods = 112.5/s and 11 pods = 207.7/s,
      then scaled `12 -> 6` cleanly after dropping load to 40/s).
- [x] Standalone `https://mesh.hyades.sh` production stack (replaced `lupiso.com` nginx container with standalone
      `hyades-caddy` automatic Let's Encrypt HTTPS + `headscale:0.29.9` + `constellation-control` + Resend
      `noreply@hyades.sh` on dedicated `hyades_net`). Verified live on 31 Dec 2026: `constellation signup --managed
      https://mesh.hyades.sh` (6-digit OTP from `noreply@hyades.sh`) -> `init` -> `token` -> `join` -> `clusters` ->
      `leave --hub` (auto-deleted both Headscale nodes on `k3s-pc` in 39 s).
- [ ] Kafka.
- [ ] Capacity forecasts for placements that were never seen, and for other kinds of applications than the test one.
- [ ] Not now (owner, 24 Dec 2026): Redis waits for the disk after every write (appendfsync always). When the SSD of agx13
      stalls, 2240 msg/s fall to 600. Without waiting it does 6050. Proposal: everysec, and the receiver confirms the disk
      (WAITAOF) before it answers the sender.

# Known limits

- All copies in a cluster share one Redis, so its CPU is counted for each of them.
- A cluster that is still adding workers sends no work away yet, although another one may have ready workers.
- The agent does not move a running worker to a better node.
- From about 2500 msg/s on agx15 the agent takes the ARCHES count of 5, because three workers were never measured. Accepted.

# Done

| Step | Date (Dec 2026) |
|---|---|
| CLI, connection to Kubernetes, node inventory | 20-21 |
| ARCHES decision part in Go, every step of 18 recorded runs identical to Python | 21 |
| Capacity learned from the running work, node profiler | 21-22 |
| Next worker and plan, `mode: Auto`: the agent scales and places by itself | 23-24 |
| Work moves to another cluster (router, receiver), the hub decides how much | 24 |
| The application installs itself in the other cluster | 24 |
| Forecast (TimesFM 2.5), optional | 24 |
| `init`, `token`, `join`, `leave`: certificates, network through Headscale | 24 |
| `clusters`, `apps`, copies without an owner stop (not yet on real clusters) | 24 |
| Repository reduced to the product, old experiments and paper removed | 24 |

Some runs on k3s-pc (home, overloaded) and agx15 (lab, helps), one run each. 0 lost and 0 done twice in all of them:

| Run | Late alone | Late with the hub |
|---|---|---|
| 24 Dec 16:21, SSH tunnel, application already on agx15 | 89% | 1% |
| 24 Dec 17:08, SSH tunnel, application installs itself, agx15 got slow | 87% | 88% |
| 24 Dec 17:45, the same after a fix | 86% | 33% |
| 24 Dec 18:58, a real load curve, hub without / with the forecast | not run | 22% / 1% |
| 24 Dec 21:45, through Headscale, application installs itself | 83% | 19% |

Late means later than 2 s. The full log of all steps is in git: `git show 65af22b:tasks/todo.md`.
