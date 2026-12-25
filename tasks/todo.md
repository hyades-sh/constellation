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
- [ ] Applications that use Secrets or ConfigMaps can go to other clusters (code & unit tests done; real two-cluster
      verification pending).
      - [x] Updated `kube.NotPortable` (`internal/kube/copy.go`) to allow Secret/ConfigMap in `envFrom`, `env.valueFrom`,
            and `volumes`, and added `ReferencedConfigs`, `RewriteConfigRefs`, `ConfigMap`, `EnsureSecret`,
            `EnsureConfigMap`, and `DeleteCopiedConfigs`.
      - [x] Updated RBAC in `deploy/agent.yaml` and `deploy/install-role.yaml`.
      - [x] Wired into `internal/cli/install.go` (bundled in `appTemplate` over mTLS, prefixed copies created before
            Deployment install) and `internal/cli/leave.go` (cleaned up on `leave`).
      - [x] Added unit tests (`TestNotPortable`, `TestReferencedAndRewriteConfigs`, `TestAdapt`) and verified with
            `go vet ./...` and `go test ./...`.
      - [ ] Verify on real clusters (`k3s-pc` -> `agx15` over Headscale) with a Consumer whose Deployment uses a Secret
            and a ConfigMap.
- [ ] Several applications at once, and a third cluster.
- [x] A volume for constellation-redis that outlives its pod (`constellation join` auto-detects default StorageClass or
      uses `--storage-class` / `--storage-size`, falls back to `emptyDir` when none exists; `leave` deletes the PVC.
      Verified on `k3s-pc` `local-path` 25 Dec 2026: stream entry survived `constellation-redis` pod deletion).
- [ ] The change to the web server of lupiso.com is only in the running container. It is lost when that is created anew.
- [ ] Kafka.
- [ ] GPU workers, in this order (discussed with the owner, 24 Dec 2026, not started):
      1. Measure slow work correctly. Today the agent counts in fixed windows of 5 s and skips windows in which nothing was
         completed. A job of 10 s would look twice as fast as it is, and with about 8 jobs per window one job more or less
         is 12%, close to the 20% drop that counts as "slower". Found by reading the code, not tried.
         No new fixed numbers: take the time between completions, estimate the error of the rate from how much these times
         vary, and accept the rate when the error is below the margin of 10% that already exists. Until then the capacity is
         unknown. A drop counts only if it is larger than the error.
      2. Learn the speed once for each GPU model and application, and use it on every node and in every cluster with that
         model. Check first whether the Jetsons have a label for it, and read their power mode. The agent only sees the total
         of all workers: the speed of one comes from adding workers one at a time.
         internal/capacity/gpu.go can use these speeds, today nothing calls it.
      3. Move GPU work between two clusters. Never tried. With exclusiveJetsonGPU the copy is refused today.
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
