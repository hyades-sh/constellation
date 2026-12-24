# Step 4b — Online capacity learning

Approved in chat after the offline test was stopped.

- [x] Allow ARCHES to start without a measured table. Preserve offline parity replay.
- [x] Learn per batch and replica count from stable, saturated intervals.
- [x] Protect cold starts and apply measured floors as evidence accumulates.
- [x] Test online decisions and run all Go tests and vet.

Review — Go 1.27.5 tests and vet passed. Estimates are in memory. The future agent must report sustained saturation and stable pods and batch. Real cluster validation remains open.

# Step 4c — Remove offline calibration at the user's request

- [x] Remove the command, temporary Deployment and Redis replay code.
- [x] Clean up dependencies and documentation. Keep ARCHES parity fixtures.
- [x] Verify tests, vet and CLI help.

Review — Go tests and vet passed. CLI help no longer lists calibrate.

# Step 5 — Observe online learning on agx15

- [x] Check constellation-test explicitly on agx15. Default context is k3s-pc. Redis, producer and testconsumer ready. workers lag and pending both zero.
- [x] Confirm cleanup of the leftover testconsumer-calibration Deployment (4 pods). Verify its stream is inactive and inspect exact keys before cleanup.
- [x] Build a read-only observer. Sample Redis and pod state within each 5 s window. Reject gaps, empty queues, restarts and batch or replica changes. Report throughput, backlog, estimates and proposed decisions without applying them.
- [x] Run Go tests and vet. Verify low traffic produces no capacity estimate.
- [x] Use bounded test traffic with fixed work per message. Compare the estimate after three valid windows with subsequent sustained throughput. Repeat with two replicas, restore baseline and check drainage.

Review — go test ./... and go vet ./... passed. Three read-only ARCHES-Fixed windows on agx15 (agx12, one pod, batch 5) showed 9.1–9.3 ACK/s, zero backlog and unknown capacity. One-second polling can miss brief queue drains. No scale or batch changes applied.

Live review — testapp/load.sh agx15 9500 35 adds rate-limited bursts with a 10k outstanding target. Batch 5, 200 tokens. First three-window median vs next three ACK/s mean: agx12 307.3 vs 304.0, agx12 + agx13 2765.6 vs 2778.2. Separate observer runs. Initial two-pod run stopped on missing group or lag. Added single-group testapp fallback for unknown lag and repeated successfully. Restored one pod, batch 5, pending and lag zero. Go tests and vet passed. Placement effects remain unresolved.

Single-pod placement check — same image digest, batch 5, 200 tokens, 35 s load. First six complete 5 s windows averaged 318.0 ACK/s on agx12 and 2451.7 on agx13. Redis stayed on agx13. Median Redis PING over 500 calls was 1.773 vs 0.111 ms, CPU probe 0.211 vs 0.148 ms. Placement and host effects are confounded. Removed temporary hostname selector and verified rollout. Pending and lag were zero before restoration.

Redis placement crossover — isolated namespace, original test Redis untouched. Docker Hub DNS failed on agx12, so the temporary Redis pod ran the original Redis 7.4.12 executable inside the cached consumer image. Producer stayed on agx13. Same consumer digest, one pod, batch 5, 200 tokens, 35 s load. First six ACK/s windows with Redis on agx12:
- agx12: 2498.1, 2470.6, 2516.9, 2500.3, 2491.8, 2483.3. Mean 2493.5. Median PING 0.158 ms.
- agx13: 386.1, 364.4, 383.3, 367.6, 373.1, 373.1. Mean 374.6. Median PING 1.702 ms.
Throughput advantage followed Redis placement. The test consumer waits for a Redis script per message. Do not generalize the multiplier to other workloads. Temporary test data, including remaining synthetic backlog, discarded with the namespace.

# Step 6 — Estimate marginal pod contribution in observe

- [x] Compare three consecutive saturated windows before and after a single pod change at fixed batch. Match surviving pods and restarts.
- [x] Report signed throughput differences separately from ARCHES decisions. Keep consumer unchanged.
- [x] Verify synthetic rate calculations, Go suite and a bounded agx15 scale test. Restore one replica.

Review — go test ./... and go vet ./... passed. agx15, batch 5, agx12 to agx12 + agx13: 322.8 to 2763.7 ACK/s, marginal +2440.9 vs separate agx13 measurement 2451.7. Transition window skipped. Restored one pod, lag zero and final XPENDING empty. Diagnostic only; shared contention or workload changes can affect the estimate.

Same-node test — Redis, producer and both consumers on agx13, batch 5, 200 tokens, 75 s bounded load. Mean ACK/s across stable saturated 5 s windows: one pod 2454.2 (5 windows), two pods 4800.3 (8 windows). Observer transition medians 2492.3 → 4819.5 (+2327.2). One transition window excluded. Removed hostname selector, restored one replica on agx12, lag and pending zero.

agx13 ramp — one ascending run, Redis and producer colocated, batch 5, 200 tokens, three parallel bounded load streams (9500 each, 25 s) per step. Four saturated 5 s ACK/s samples per step, then mean and marginal change. One replica restored, selector removed, lag and pending zero.

```csv
pods,w1,w2,w3,w4,mean,delta
1,2477.1,2474.4,2478.3,2471.3,2475.28,2475.28
2,4845.4,4683.5,4747.4,4794.4,4767.67,2292.40
3,6986.2,7035.2,7035.1,7012,7017.13,2249.45
4,9113.7,9152.2,9084.9,8886.8,9059.40,2042.28
5,10979.9,11007.7,10812.1,11108.3,10977.00,1917.60
6,12490.8,12460.1,12428.7,12474.9,12463.63,1486.63
7,13408.3,13843.1,13615.5,13648.8,13628.92,1165.30
8,14301,14294.4,14328.2,14344,14316.90,687.98
```

Repeated agx13 ramp with CPU and Redis metrics — see agx13_cpu_redis.csv. Same load settings, 4 x 5 s saturated windows per step. Concurrent 19 s probe in one consumer per step: /proc/stat (exclude idle and iowait), PID 1 CPU, Redis INFO deltas, used memory at end, PING every ~50 ms. Probe includes client scheduling. Redis main thread and consumer percentages use one core as denominator. No evictions or rejected connections. One replica restored and queue drained. Latency increased but no hard CPU ceiling proven.

agx13, 2000 work units — same batch, ramp, load and resource probe as 200. Both producer paths used 2000. Aggregate counters confirmed 531077 ACKs / 1062154000 work units and no errors. Step 1 initially had two rejected windows (528.1, 537.1 valid ACK/s). Repeated after step 8 for four valid windows. See agx13_cpu_redis_2000.csv.

Workload step — isolated test stream on agx13, one unchanged consumer, batch 5, rolling median of three 5 s rates. No controller restart or applied actions. First run: 4.23 s until first heavy ACK, estimate 548.4 after two heavy windows. Second run: local monotonic receipt times 25.379 s (first 2000-unit writes, 9995 outstanding), 29.418 s (first observed heavy ACK), 40.514 s (estimate within 10% of prior 537.5 ACK/s reference, stayed inside on next two valid windows). After switch, ACK/s vs estimate: 2062/2431.9, 555.3/2062, 544.7/555.3, 528.5/544.7, 561.5/544.7. Last window skipped by observer. Times approximate, include transport and polling. Both runs drained, zero errors and restarts, temporary deployments and keys removed.

# Step 7 — Faster response to capacity drops

- [x] Accept a saturated rate at least 20% below an established estimate immediately. Restart median history on a drop.
- [x] Verify noisy intervals, recovery and replay of the prior step.
- [x] Repeat the 200 to 2000 workload change on agx13 with the same 10% band.

Review — go test ./... and go vet ./... passed. Replay of prior rates reached 555.3 one 5 s window earlier. Live agx13, one pod, batch 5: switch at 25.487 s, first heavy ACK at 29.471, estimate 2494.1 → 1744.4 at 31.414 → 543.5 at 36.397. Within 10% of 537.5 after 6.926 s from first heavy ACK, 10.910 s from switch. Four further estimates stayed in band. Zero errors and restarts. Queue drained and temporary deployment and keys removed. Single-run comparison; a transient saturated dip of 20% can lower the estimate.

Single-pod agx13 CPU cost — separate stream, batch 5, four busy windows per workload (agx13_cpu_cost.csv). Net CPU subtracts measurement process CPU from cgroup usage. PID 1 uses /proc/1/stat. Independent process_time_ns benchmark of unchanged process_tokens in the same container before traffic (microseconds/call, 1M work units per trial):
pure_us 200 0 151.497
pure_us 200 1 150.322
pure_us 200 2 150.161
pure_us 200 3 149.467
pure_us 200 4 149.835
pure_us 200 5 150.038
pure_us 2000 0 1527.568
pure_us 2000 1 1527.406
pure_us 2000 2 1526.374
pure_us 2000 3 1526.215
pure_us 2000 4 1527.191
pure_us 2000 5 1527.503
Both loads drained. No errors or restarts. Temporary stream keys and deployment removed.

agx12 CPU transfer check — Redis on agx13, single consumer batch 5. Four ~5s saturated windows per load, 400 PING samples per load. See agx12_cpu_ping.csv. Prediction frozen at 263 ACK/s for 2000, observed 150.33 (+74.95% prediction error). CPU adjusted for probe and cross-checked against PID 1. Pure process_tokens reference measured separately before load. No errors or restarts, streams drained and test resources removed.
pure_us 200 0 152.947
pure_us 200 1 153.102
pure_us 200 2 152.982
pure_us 200 3 152.076
pure_us 200 4 152.505
pure_us 200 5 152.456
pure_us 2000 0 1551.449
pure_us 2000 1 1536.086
pure_us 2000 2 1534.224
pure_us 2000 3 1538.582
pure_us 2000 4 1536.824
pure_us 2000 5 1536.138

CPU diagnostics — research/results/agx_cpu_diag.csv. Sequential single test pod on each node, batch 5, Redis on agx13. PID 1 utime/stime from /proc/1/stat. Every 50 ms sample scaling_cur_freq of last CPU used by PID 1 (truncated MHz) and CPU thermal zone. Both MAXN mode 0, schedutil, tegra194, 729600 to 2201600 kHz, lowest listed CPU thermal trip 70 C. agx13 nvpmodel could not read EMC cap. No frequency settings changed. CPU placement and Redis locality vary together, so this is not a causal isolation test. Both runs drained; temporary deployments and keys removed.

# Node frequency analysis — agx12

- [x] Diagnose the interior fixed point against measured busy time.
- [x] Test log demand interpolation holding out each workload, compare all six, retain the original forecasts.

Review — the normalized fixed point implies 80% busy away from clamps. At 5000 observed 74.47% and 2.013 ms off CPU. Leave-one-load-out interpolation improves the 5000 rate error to 2.12% but worsens 2000 to 21.71%. Endpoint folds retain original estimates. Exploratory only; no controller changes.

# Step 8 — Passive node collector

- [x] Discover CPU policies and sensors. Sample frequency at 50 ms, CPU and scheduler at 100 ms, memory and temperature at 1 s. Emit five-second JSON summaries.
- [x] Test counter handling, validate Go code and cross-build.
- [x] Run unprivileged on agx12 and agx13, compare metrics and collector overhead. No active characterization.

Review — go test ./... and go vet ./... passed. Static Linux arm64 and amd64 builds verified. Temporary unprivileged arm64 runs on agx12 and agx13 emitted 6 x 5 s records each, starts 4.24 s apart. Per process overhead across the two runs was 1.27–1.32% of one core and 10.1–10.3 MiB peak RSS. Both hosts had sched_schedstats disabled and no readable CPU PSI, reported null. No pod throttle attribution, persistent DaemonSet, learner or active load in this step.

# Step 9 — Optional hardware characterization

- [x] Add an explicit Linux-only single-worker benchmark, separate from passive collection.
- [x] Measure actual thread CPU time, off-CPU time, policy frequency and temperature. Compare matched duty cycles and sweep fixed waits.
- [x] Verify on agx12 and agx13 with default governors. Remove temporary binaries.

Review — go test ./..., go vet ./..., Linux arm64 vet and static arm64/amd64 builds passed. Initial per-burst CPU accounting overshot short targets. Replaced with monotonic wall-time bursts and whole-window thread accounting, then repeated both runs. Only final results retained. CPU 2 (policy0, shared by CPUs 0–3), 8 profiles x 6 s x 2 orders. See characterize_summary.csv. No governor changes. At 6/2 ms agx12 ranged from 862.8 to 1264.3 MHz across passes. Other policy members and previous load were not isolated. No fitted model or passive updates yet.

# Step 10 — Offline hardware-based node model

- [x] Fit monotone per-node frequency curves using characterization data only.
- [x] Solve frequency and throughput together with the existing CPU and delay assumptions.
- [x] Score six agx12 workloads and check separate single-pod runs. Compare with previous baselines.

Review — hardware_node_model.py fits monotone per-node curves from characterization only and bisects the steady-state utilization equation. The application side retains the original agx13 CPU and wait calibration and historical PING inputs. Six agx12 rate and frequency means checked against raw windows. Frequency MAPE 7.785% → 3.478%, throughput 8.480% → 5.201%. First three light loads regressed slightly. Endpoints clamp outside measured duty cycles. Offline, single-worker, default governors only; no deployment or runtime changes.

# Step 11 — Offline multi-pod capacity model

- [x] Estimate shared Redis service demand from the two single-pod profiles only.
- [x] Combine the hardware curve and a closed queue model. Compare with linear scaling on 2–8 pods.
- [x] Verify invariants and score both workloads plus the independent 200-unit run.

Review — multipod_model.py uses two single-pod utilization points to estimate shared service and background, then approximate closed queue mean value analysis with hardware curves. Effective service 68.91 us/ACK. Checked single-worker identity, zero-service linear behavior, service ceiling and recorded means. MAPE for 2–8 workers: 200 units 14.30% linear vs 4.51% model (earlier run 14.20% vs 4.57%); 2000 units 1.41% vs 1.81%. Both workload profiles needed for calibration. No measured multi-worker frequency or per-request service timing. Fixed service demand overpredicts high-load Redis utilization. Offline only.

# Step 12 — Online Redis service demand replay

- [x] Keep the existing single-pod baseline and background assumption.
- [x] Predict each next step before observing its Redis CPU and throughput.
- [x] Compare the frozen and adaptive models and check for lookahead.

Review — redis_online.py reproduces the fixed estimates and checks that replacing the current observation cannot alter its prediction. Equal-weight MAPE over 14 non-reference points fell from 3.160% to 2.254%. At 200 units, 8 pods, the new estimate overshot by 9.0%. The earlier throughput-only ramp lacks Redis counters and was excluded. Offline replay only.

# Step 13 — Distributed consumers on agx12 and agx13

- [x] Freeze predictions using only previously measured single-worker and hardware inputs. Share one Redis queue.
- [x] Compare with historical 1+1 and isolated placements for both work profiles.
- [x] Check saturation, errors and cleanup. Score against simple addition.

Review — distributed_model.py froze predictions before the live run. Two-class shared queue approximation with fixed Redis demand from single-pod profiles. Batch 5, Redis on agx13, four saturated 5 s windows per placement and workload. 1+1 estimate 2771.21 vs historical 2763.7 and 2778.2. distributed_score.py verified 32 windows, zero errors and matching work totals. New-run MAPE 0.59% vs 1.37% independent addition, with a slight regression at 2000 units. Total ACKs only. Temporary deployments and four keys removed.

# Step 14 — Redis on agx12

- [x] Freeze predictions using prior agx12 Redis PINGs and unchanged shared demand.
- [x] Repeat isolated distributed experiment with Redis on agx12 and load producer on agx13.
- [x] Compare both placements and clean up.

Review — isolated agx12 Redis 7.4.12 executable in cached consumer image, producer pinned to agx13, original Redis unchanged. Forecast frozen using prior 0.158/1.702 ms PINGs and existing agx13 service demand. All 32 windows passed work and saturation checks (minimum sampled XLEN 3480). MAPE 29.341% for 200, 4.543% for 2000, overall 16.942%. Light-load 3-pod ranking reversed. No concurrent clock or per-node throughput measurements. Namespace removed. Prior agx13 scores reproduced.

# Step 15 — Distributed replay with telemetry

- [x] Repeat all eight placements/work profiles, isolated Redis on agx12.
- [x] Align Redis CPU, command latency, consumer CPU and frequency samples with node collector windows.
- [x] Compare with previous run, verify placement, saturation, errors and teardown.

Review — distributed_instrumented.csv has 32 valid saturated windows with unchanged forecast inputs. Run python3 -B research/experiments/distributed_diagnosis.py for the summary and detail. Corrected agx12 timestamps by +4.315 s (Redis TIME offsets 4.3147 and 4.3135). CPU group overlap uses last scheduled logical CPU sampled every 100 ms and nearest samples, not verified simultaneous execution. Light-load 1+1 vs 2+1 decreased 0.4% this time. Redis and local consumer frequencies covary with EVAL time and throughput. No direct causal separation. Collector and probes add load. Test namespace deleted.

## Approved project layout
- [x] Separate experiments, measurements, forecasting and archived prototypes.
- [x] Consolidate the agx12 launchers and update paths and documentation.
- [x] Verify data integrity, Python replays, shell syntax, Go tests and vet.

- [x] Keep recorded capacity loading in test builds only.

Review — Go 1.27 vet and tests passed. Verified 430 files by SHA-256, checked shell and Python syntax, and ran offline replays in a temporary copy. Redis dynamic replay reproduced the original CSV byte for byte. No cluster experiments were launched.

## Remove legacy calibration tests
- [x] Remove the legacy JSON reader and its tests while retaining policy parity and online tests.

Review — Retained the original policy inputs in the native test format. Go vet and uncached tests passed.

## Go capacity model and ARCHES integration
- [x] Port frequency interpolation, shared Redis queue, online demand fit and CPU limits.
- [x] Connect saturated observations to the online floor and expose forecasts in observe.
- [x] Check Python parity, fallback behavior, Go tests and real read-only observation.

Review — Go 1.27 vet and uncached tests passed. Eight fixed-placement predictions and three chronological Redis replays matched Python. A four-window read-only observation in a temporary agx13 deployment with a 500m Redis limit produced batch-5 forecasts. The expert suggested batch 20, so that run validates data collection only. Profile-driven floor behavior was tested separately. The temporary namespace was deleted.

## Automatic capacity profiles
- [x] Discover eligible nodes, collect passive CPU policies and Redis RTTs, optionally characterize each node.
- [x] Derive application demand from a stable, saturated single-consumer interval and feed generated profiles into ARCHES.
- [x] Check Go tests and compare frozen forecasts against separate runs on all agx15 nodes.

Review — Go vet and uncached tests passed. The first run collected hardware but missed the load trigger. The corrected harness froze four forecasts before running the four single-pod validation stages in constellation-auto-1797894840243329000. All 16 windows passed work, error and backlog checks. Reference agx13 was excluded from transfer MAPE. No host configuration changes. Automatic app sampling currently uses the single-process TestApp contract.

## Per-pod attribution
- [x] Estimate group completions from stream and group counters and attribute by CPU work.
- [x] Compare against independent successful completions in an isolated four-node run.

Review — Go tests and vet passed. Four-pod TestApp run constellation-shares-1797895740163047000 had unknown lag. Used its atomic ACK-delete contract to measure the aggregate. Independent successful counts matched in both runs. CPU-weighted shares remain diagnostic. A separate explicit batch ACK stream without TestApp counters measured 48.8 msg/s. Temporary namespaces deleted.

## Observe agent
- [x] Define a namespaced Consumer CRD, least-privilege RBAC and one continuous controller.
- [x] Restore generation-bound capacity from status and verify Go tests and builds.
- [x] Exercise the real agx15 deployment, status, restart and Observe-only permissions.

Review — Go vet and uncached tests passed. agx15 / constellation-observe-check, ARM64 image observe-17979c. Explicit ACK fixture, batch 5, one pod. Learned 49.0069 msg/s, restored the same cell after restart with zero backlog at first publication. A second 1900-message burst produced a recommendation of 8 while the Deployment remained at 1. Auto rejected by schema and scale patch denied by RBAC. Agent and idle fixture retained in the isolated namespace. Existing constellation-test unchanged.

## Cold-start profiles and examples
- [x] Generate hardware and TestApp profiles without archived measurements.
- [x] Record forecasts before 1–8 pod tests, score and restore the workload.
- [x] Group examples, fix references, review imported artifacts and verify.

Review — Fresh TestApp profile generated by the one-shot agent profile command on agx15. Remote reference from agx12 failed the Redis service bound, so the final run uses the optional isolated Redis-local TestApp fixture and a new four-node characterization. No archived inputs to the forecast. All eight forecasts were high. MAPE 4.82%, 2–8 MAPE 4.21%. Previous predictions scored afterwards on these same placements give 2.92%. Restored one pod, empty queue, no residual probes or private Redis keys. Profile mounted from constellation-fresh-auto. Go tests, vet, Python parsing and shell syntax passed. Imported ArcherGraph examples reviewed statically only.

## Whisper multi-GPU model
- [x] Measure each warmed GPU worker separately and freeze a Go prediction.
- [x] Compare against new two-node batches and release test resources.

Review — agx15 Orin and agx2 Xavier, Redis on agx13. Separate 20-clip profiles, then three 40-clip joint trials. Predicted 1.6589 clips/s, pooled observed 1.6571, MAPE 0.76%. Same synthetic clip throughout. Go vet and tests passed. Namespace removed after checking zero pending and lag.

## Whisper duration model
- [x] Fit per-device service time from varying Turkish clip durations.
- [x] Freeze predictions, test unseen texts and durations, release GPUs.

Review — Fresh 8/8 split, three passes per GPU, MAPE on per-clip means 5.55% Orin and 3.73% Xavier. One synthetic voice. Vet and tests passed. Test namespace deleted.

## Payload-free online cost
- [x] Replace payload-bearing metadata reads and add local counters with online RLS.
- [x] Score pre-update predictions on TestApp and Whisper, release test resources.


Review — Two 10-window runs on agx15. CPU cost MAPE 26.06% TestApp, 18.31% Whisper. GPU busy cost MAPE 17.01%. Previous-window baseline was better on both step changes. No payload reads in the observer. Observe image updated, both queues drained, test namespace removed. Tests and vet passed.

## Online change detection
- [x] Detect simultaneous cost changes and log paired predictions before updating.
- [x] Repeat both live step loads, score all predictions, release resources.

Review — Both shifts detected in window 5. Cycle MAPE 12.87% to 6.53% on TestApp and 20.47% to 12.17% on Whisper. Persistence was still better on both step loads. Tests and vet passed. Queues drained and namespace removed.

## Variable load comparison
- [x] Replay bounded trace-shaped arrivals with changing costs on both workers.
- [x] Score all three methods on matched next windows and release the lab.

Review — Both workloads completed 24 consecutive saturated windows. Previous-window persistence had the lowest MAPE for all seven metrics. 92,043 TestApp messages and 195 Whisper jobs drained. Lab namespace removed. See tasks/fluctuating/summary.csv.

## Adaptive ACK window
- [x] Compare the rolling ACK estimate with fixed windows on the same live signals.
- [x] Verify paired errors and clean up the isolated namespace.

Review — 23 paired predictions per workload. Throughput MAPE fixed/count 7.28/6.36% TestApp and 20.47/23.27% Whisper. Retain opt-in behavior. Vet and tests passed.

## Automatic Consumer profiling
- [x] Share passive cost measurements with the in-cluster profile path. No application exec or injected jobs.
- [x] Persist node observations and derive placement profiles from Consumer YAML.
- [x] Verify math, guards, manifests, Go tests and Linux build. No new capacity trials.

Review — Go 1.27.5 uncached tests, vet and static Linux arm64 build passed. agx15 server dry-run accepted the CRD, RBAC, controller, profiler and example. No live install or workload test. Placement transfer requires one stable busy serial worker, readable CPU frequency and a dedicated Redis instance. Shared Redis and exclusive Jetson GPU use cost-only mode.

## Multi-replica passive profiling
- [x] Sum all local CPU counters and align node windows on Redis time.
- [x] Count group completions once and learn a profile at the current placement.
- [x] Separate larger workloads from the eight-pod policy. Test lifecycle and math without any workload changes.

Review — Go 1.27.5 uncached tests, vet, static Linux arm64 build and agx15 server dry-run passed. Synthetic unit checks cover 5-pod cold start, split nodes, missing and misaligned observations, single counting of ACKs, transfer to 6 pods and the 50-pod approximation. No installation, scaling or live workload tests. Accuracy on live multi-pod starts remains unverified.

## Live five-pod cold start
Review — constellation-fleet-5435054/README.md and scores.csv. Real Jetsons, synthetic TestApp. 645,718 validation messages, 5 held-out placements. Frozen MAPE 12.61%, live MAPE 17.59%, linear MAPE 41.19%. No late profile used for scoring its own placement.

# Next worker recommendation (ARCHES.md, first slice)

Approved 23 Dec 2026. Observe only. The ARCHES recommendation stays as it is.

- [x] Fit: check node by node where one more pod could be scheduled. Report unchecked rules.
- [x] Candidates: forecast the current placement plus one worker per node from history.
- [x] Required rate: share one formula with the ARCHES floor.
- [x] Publish status.nextWorker. Update the CRD, RBAC and deploy/README.md.
- [x] Skip with a reason while scaling, at maxReplicas or the policy range, for GPUs and shared Redis.
- [x] Unit tests for the cases listed in ARCHES.md.
- [x] Run the suite on the Mac (Go 1.27.5, client-go 0.38). Clean, reported by the owner on 23 Dec.
- [x] Try it in a separate test namespace (constellation-next on agx15, 23 Dec).
- [ ] Separate step, needs a go-ahead: compare with archived results, then decide how candidate rates enter the floor.

Review — go vet and all tests passed in Claude's workspace with Go 1.24.7 and client-go 0.33.13,
including the unchanged Python parity replays. No cluster was contacted. The measured reference is
tied to the exact pods, because the policy table is keyed by batch and count and can hold a rate from
another placement with the same count. The pending-rollout branch lives in the agent loop and has no
unit test. The profiler now has its own ServiceAccount, so only the agent can get cluster-wide list access.

First live check, 23 Dec 2026, agx15 in namespace constellation-next. One consumer on agx12, Redis on
agx13, batch 5, 200 tokens, queue kept at 6000. Current 306 msg/s (Measured), required 434. Forecast for a
second worker: agx12 623, agx13 938 (fallback, pooled CPU cost), agx15 674, agx2 731. Advised agx13.
ARCHES recommended 8. The feeder refills the queue, so incoming follows completions and the required
rate is not an independent demand. On 21 Dec agx12 + agx13 measured 2766 msg/s, so the agx13 forecast
looks far too low. next_compare.py measures all four options.

next_compare.py, same setup, first visit to every two-worker placement (one run, 40 s each).
Data in research/results/next_worker_20261223-0138.json.

| second worker | forecast | measured | error |
|---|---|---|---|
| agx12 | 627 | 672 | -7% |
| agx13 (Redis host) | 914 | 2583 | -65% |
| agx15 | 655 | 809 | -19% |
| agx2 | 692 | 683 | +1% |

Advised agx13 and agx13 was best. The rule "add beside Redis" makes the same choice, so this shows no
advantage over it. MAPE 22.9%, 9.0% without agx13. The model had never seen a worker beside Redis and used
the remote history. The likely cause is the wait correction (calls per message times the PING difference),
which removed only part of the remote wait. This is not proven. One consumer gave 315 before and 317 after.
Until a layout has its own history, use a fallback forecast to rank nodes, not to size the replica count.

Second visit, same installation, 23 Dec 10:57. Data in research/results/next_worker_20261223-1057.json.

| second worker | forecast | measured | error |
|---|---|---|---|
| agx12 | 630 | 657 | -4% |
| agx13 | 2409 | 2750 | -12% |
| agx15 | 655 | 789 | -17% |
| agx2 | 683 | 673 | +1% |

MAPE 8.7%. The agx13 error fell after one visit to that layout (source: mixed history). agx13 was advised and
best again. agx15 stays about 17-19% too low in both runs. The reason is unknown.

# Node-aware worker count (approved 23 Dec 2026, Observe only)

Finding: ARCHES publishes max(expert proposal, floor). In both live checks no cell above the current
count was measured, so the floor was at most 2 and the 8 came from the expert. A better floor can only
raise the count. It cannot correct an expert that asks for too many workers.

- [x] Publish the expert proposal and the floor next to recommendedReplicas.
- [x] Extend nextWorker to a plan: add one worker at a time on the best node, recompute layout, Redis load
      and free resources after each, stop when the required rate is met. Publish count and nodes.
- [x] Use a fallback forecast to pick a node only. Stop counting at a layout without its own history.
- [x] Feed a fixed arrival rate (examples/testapp/next_rate.py). The current feeder refills the queue, so demand follows throughput.
- [x] Compare on agx15: does the planned count keep up with the arrivals, and does the expert's count?
- [ ] Afterwards, owner's decision: may the plan lower the expert's count? Observe only until then.

Code review — vet and all tests passed in Claude's workspace. next_rate.py was only tried there against a
stub kubectl and a local Redis. The Mac suite and the live comparison are still open.

Fixed-rate check on agx15, 23 Dec 11:22, one run of 45 s each, batch 5, 200 tokens. Data in
research/results/next_rate_20261223-1122.json.

| msg/s | choice | workers | nodes | done msg/s | later than 2 s |
|---|---|---|---|---|---|
| 1500 | plan | 2 | agx12,agx13 | 1500 | 0.0% |
| 1500 | ARCHES | 8 | agx12,agx13,agx15,agx2,agx12,agx13,agx15,agx2 | 1500 | 0.0% |
| 3000 | plan | 3 | agx12,agx13,agx13 | 3000 | 0.0% |
| 3000 | ARCHES | 8 | agx12,agx13,agx15,agx2,agx12,agx13,agx15,agx2 | 3000 | 0.0% |

Both kept up. The plan used 2 and 3 workers, the ARCHES count was 8 each time (expert 8, floor 2). One worker
fewer would not have been enough: one on agx12 does about 310 msg/s, agx12 + agx13 did 2583-2750.
Limits: constant load, layouts already measured, one workload. The 8 was requested while one worker was
overloaded. In a closed loop ARCHES decides again every 5 s and may come down, so this does not show that
it stays at 8. The plan cannot remove workers yet.

# Closed-loop comparison (approved 23 Dec 2026, Observe only)

- [x] Let the plan drop workers: only if the smaller placement has its own history and still meets the required
      rate. Rate used: the highest of the last 60 s. Nothing is dropped before 60 s were observed.
- [x] Combined rule to test (in examples/testapp/next_loop.py, not in the agent): use the plan if it meets the required rate on measured layouts, else ARCHES.
- [ ] Same changing load for ARCHES alone and for the combined rule. The test script applies the counts, the
      agent stays in Observe. Report late messages, worker-seconds and scaling actions. Repeat runs.
- [ ] Then the owner decides whether the combined rule becomes the recommendation.

next_loop.py: 8 minute load, 200 to 3000 to 800 to 2500 to 200 msg/s. ARCHES workers are placed by the
Kubernetes scheduler in a second Deployment, planned workers are bound to the planned nodes. Tried only
with a simulated cluster and a local Redis so far.

First run, agx15, 23 Dec 11:41 (research/results/next_loop_20261223-1141.json), 636000 messages each.

| | worker-seconds | average workers | late > 2 s | longest queue | actions |
|---|---|---|---|---|---|
| ARCHES | 3232 | 6.7 | 0 | 63 | 7 |
| plan | 1140 | 2.4 | 183 | 1122 | 6 |

Do not use this as a comparison with ARCHES. Replaying the recorded load through internal/arches shows that
the 8 workers came from our online floor (step 4b), not from the experts, which asked for 1 to 5:
- It adds a worker whenever the backlog grew since the last window. At 200 msg/s a backlog going from 2 to 3
  messages counted. 60 messages at 3000 msg/s are 20 ms of work.
- It never goes below the current count unless a smaller count was measured, so 8 stayed at 200 msg/s.
The 183 late messages of the plan came at about 71 s, when the ramp started with one worker.

- [x] Floor: ignore a growing backlog that is negligible against the SLO. Growth counts only if the wait, backlog
      beyond one batch per worker at the last completion rate, uses at least the margin (10%) of the SLO.
      TestOnlineColdStart expected a third worker for 10 messages held by two workers; it now uses a real
      backlog. Replaying the first run: the floor no longer climbs at 200 msg/s. The rule that keeps the current
      count when fewer workers were not measured is unchanged.
- [x] Repeat the comparison three times after that.

Three repeats after the floor fix, 23 Dec 12:09 (research/results/next_loop_20261223-1209.json).

| | worker-seconds | late > 2 s | longest queue |
|---|---|---|---|
| ARCHES | 1972, 1949, 1953 | 0, 0, 0 | 65, 64, 64 |
| plan | 1137, 1139, 1145 | 5081, 0, 139 | 3481, 736, 2086 |

42% fewer worker-seconds, but late messages in two of three runs, so this is no win for the plan. The start was
not equal: Kubernetes put the first ARCHES worker on agx13 (about 2450 msg/s), the script put the planned one
on agx12 (about 310 msg/s). All late messages came at 72-81 s, before the second planned worker was ready.
ARCHES went from 1 to 5 once and stayed there: the experts asked for 5, later the floor kept 5.

- [x] next_loop.py: same starting node for both, status read every second, one warm-up each.
- [x] Repeat three times with the equal start.

Three repeats, both started where Kubernetes put the first worker, 23 Dec 13:10
(research/results/next_loop_20261223-1310.json). 636000 messages per run.

| | start | worker-seconds | late > 2 s | longest queue |
|---|---|---|---|---|
| ARCHES | agx13, agx13, agx13 | 1989, 1962, 2122 | 0, 0, 0 | 63, 65, 64 |
| plan | agx13, agx12, agx13 | 1014, 1141, 1017 | 0, 0, 0 | 383, 537, 178 |

The plan used 48% fewer worker-seconds and nothing was late, also in repeat 2, where Kubernetes gave it the
slower node. Limits: one application, one load shape, one cluster, layouts measured beforehand. Part of the gap is
ARCHES not scaling down: after the load fell the experts asked for 1, the online floor kept 5. Summing
only the expert proposals over the same runs gives 1208, 1186 and 1238 worker-seconds, so against an ARCHES
that could scale down the saving would be near 13%, not 48%. That is an estimate from the log, not a run. The worst
estimated wait of the plan was about 1.2 s of the 2 s SLO (repeat 2, 68 s), so its reserve is thin.
Known weakness: at the end the plan kept agx2 and removed the faster agx13, because a worker alone beside
Redis was never measured. It cannot move a worker.

- [x] Owner's decision (yes, 23 Dec): use the combined rule (plan if it meets the required rate on measured layouts, else
      ARCHES) as recommendedReplicas in the agent, still Observe only.

# Combined recommendation in the agent (23 Dec 2026)

- [x] recommendedReplicas = plan if it meets the required rate, else the larger of ARCHES and plan.
      New fields archesReplicas and recommendationSource (Plan or ARCHES).
- [x] While messages wait (at least 10% of the SLO), the current completion rate is the capacity, so a node
      that slowed down does not pass for sufficient. If nothing completes, ARCHES decides.
- [x] next_loop.py applies recommendedReplicas for the plan side and archesReplicas for the ARCHES side.
- [x] Mac suite, then one live repeat of next_loop.py with the rule in the agent (23 Dec 14:42,
      research/results/next_loop_20261223-1442.json): plan 757 worker-seconds, ARCHES 2162, nothing late on
      either side. Kubernetes started ARCHES on agx12 and the plan on agx13, so the starts were not equal.

Open afterwards: moving a worker to a better node, a second application, who applies the count (still nobody).

# The agent scales by itself (23 Dec 2026)

Opt-in with spec.mode: Auto. Observe stays the default and never writes to workloads.

- [x] Auto applies recommendedReplicas through deployments/scale, only on a stable placement with a fresh window.
- [x] Workers with schedulerName: constellation are bound by the agent to the planned nodes. Without it
      Kubernetes places them and the next plan starts from there.
- [x] When scaling down, the workers that the plan drops are removed first (pod-deletion-cost).
- [x] Separate Role for the write permissions, status.lastScale, docs, tests.
- [x] A scale-up whose workers are not ready after 2 minutes is undone; none is added for 5 minutes.
- [ ] Live test from a cold start: examples/testapp/next_auto.py. The script only sends messages.

First live try, 23 Dec 18:00: the agent scaled 1 -> 8 but the new workers stayed Pending and it went back to 1
after two minutes, as designed. Cause: client-go allows 5 requests/s by default, the agent needs more
(about 4 per Consumer and second) and had none left to place the pods.
- [x] QPS 100, burst 200. Placement may take 5 s. lastScale survives errors and restarts of the agent.
- [x] Removing workers no longer goes one by one. It takes the smallest subset of the current workers that was
      measured and meets the last minute's demand. Otherwise unmeasured counts in between kept 8 workers.
- [x] Whole agent loop run in Claude's workspace against a simulated API server, a real Redis and real
      consumers: 1 -> 8, placed on both nodes, ready in 8 s. No profiler there, so the plan was not covered.
- [x] Repeat next_auto.py on agx15 (24 Dec 00:32, research/results/next_auto_20261224-0032.json). Scaling,
      placement and 8 -> 1 worked, nothing late in 2 x 636000 messages. But 6.2 workers on average: it climbed
      to 8 while two or three kept up.

Cause: one waiting message counted as "workers at their limit", so the arrival rate was learned as their
capacity and the 10% margin always asked for one more. Replaying the load in a simulation of the decision
loop gave the same climb (6.2 workers).
- [x] At the limit now means: a further batch per worker and 100 ms of work wait at every reading.
- [x] While workers keep up on nodes that were never measured, no worker is added. A fallback forecast no longer
      counts as the current capacity.
- [x] Measured rates are remembered per placement (status.profileHistory.measured) and used for later plans.
- [x] Simulation after the changes: 2.7 to 2.9 workers, nothing late.
- [x] Agent loop with a simulated API server, real Redis and real consumers: 1 -> 8 -> 1.
- [x] Repeat next_auto.py on agx15 (24 Dec 11:34, research/results/next_auto_20261224-1134.json). The agent alone,
      from a cold start. Workers on average 3.2 and 3.2, before 6.2. Late: 790 of 636000 in the first run, all at the
      first ramp, 0 in the second. At 2500 msg/s and more it still goes to the ARCHES count of 5, because
      three workers were never measured. Accepted for now.

# Second cluster, first slice: move messages from A to B (approved 24 Dec 2026)

Goal: prove that work can leave a full cluster. The rate is set by hand. No hub, no forecast yet.
Design: router beside the path, settled 18-20 Dec (claude.ai project, router_design.md and setup_design.md).

- [ ] Second cluster: k3s-pc, the owner turns it on when needed. First test: two namespaces on agx15. Then check
      that the clusters reach each other and decide on Headscale.
- [x] Router in A's agent: joins the app's consumer group, takes messages at the given rate, sends batches over gRPC.
- [x] Receiver in B's agent: writes them into B's Constellation Redis with t0, then confirms. A acknowledges and
      deletes only after that. Messages that have t0 are never sent on.
- [x] A's ARCHES gets incoming minus forwarded.
- [x] Rate by annotation, not in the spec: a new generation would discard the learned capacity.
- [x] Claude's workspace, real Redis: lost answer, target away and back, sender crash, wrong application. Both
      agents with two Redis servers and real consumers: 104987 sent, 17078 done in B, 0 lost, 0 twice.
- [x] Test on agx15: examples/testapp/forward.py counts every message and switches B's agent off for 30 s
      (24 Dec 12:40, research/results/forward_20261224-1240.json, two namespaces on one cluster). 270000 sent,
      235032 done in A, 34968 in B, 0 lost, 0 twice. About 350 msg/s left instead of 1000: A's workers kept up and
      emptied the queue first. 3003 late, all in A.
- [ ] Open: mTLS (comes with init/join), a volume for constellation-redis that outlives its pod.
- [ ] Next slice: the hub decides the rate. Then forecasting.

# Hub, first slice: it decides how much work leaves (approved 24 Dec 2026)

Design: claude.ai project, hub_design.md. This slice has no forecast, no remote deploy and no MILP.

- [x] `constellation hub`: agents call it every round over gRPC (they dial out, so NAT is no problem).
- [x] Report per app: load, backlog, capacity, free space, SLO, latency to the other clusters.
- [x] Decision, a pure function with unit tests: only the work that the home cluster cannot do leaves. Shortest
      SLO first, cheapest feasible target first, never more than the target has free, no back and forth.
- [x] A target whose capacity was never measured gets what its ready workers should do by the slowest known
      worker, plus a quarter. The first idea, starting with half, took two minutes until B did its part.
- [x] The target learns how much is wanted from it, as its required rate. The home cluster learns what it keeps, so it
      removes no workers while its work leaves.
- [x] The answer sets the router's rates, one sender per target. Without a hub the last rates stay for a minute,
      then every cluster works alone. Without HUB the annotation still works.
- [x] A new agent returns what the old one took and did not finish to the queue (before: sent it to the one target).
- [x] Claude's workspace: hub, both agents with a simulated API server, two real Redis servers, real consumers.
      A limited to 2 workers (about 350 msg/s), 700 msg/s for 3 minutes, hub off for 20 s: 135995 sent, 64912 done
      in B, 0 lost, 0 twice. B did its part about 40 s after the jump. Until the backlog was gone messages were late.
- [x] Test on agx15: examples/testapp/hub.sh up, then hub.py. A may run 2 workers, gets 1.5 times what they do, once
      alone and once with the hub (24 Dec 13:54, research/results/hub_20261224-1354.json, both sides on the same
      nodes, one run each). 735660 messages each, 0 lost, 0 twice.
      Late: 98% alone, 23% with the hub. All done after 280 s and 206 s. Worker-seconds: 841 and 1898.
- [x] B went from 1 to 8 workers at once and stayed there: ARCHES asked for 8. That stays. ARCHES chooses worker
      counts, also for remote work (owner, 24 Dec). The hub's own count rule is removed, it was never used.
- [ ] From about 150 s on B did 400 to 650 msg/s instead of 1750, with the same 8 workers. They waited for B's
      Redis: 11.4 of 12.2 ms per message, and a PING took 8 ms even on its own node, with 11% of a core used.
      Suspect: appendfsync always, every single write waits for the disk. Not confirmed: redis_disk.sh (24 Dec 14:16)
      wrote for 45 s at a steady 6500 to 6900/s (everysec: 68000/s), and the rewrites of the AOF took 0.1 s. Look
      again if it comes back.
- [ ] Open: overload is only seen when it is there. A forecast would start B earlier. Clusters that are still adding
      workers send nothing yet, although B may have ready ones.

# Real second cluster: k3s-pc (approved 24 Dec 2026)

Checked 24 Dec 14:37 (research/results/k3s_pc_check.txt). k3s-pc: 192.168.1.x, amd64 PC and arm64 Raspberry Pi ready, a
third node (Tegra) not ready. agx15: 192.168.50.x. They cannot reach each other: agx15 is in the lab behind VPN
and SSH, k3s-pc at the owner's home. Neither is public. The Mac reaches both. Headscale will need a server that
both can reach.

- [ ] First test over an SSH tunnel on the owner's Mac, no Headscale yet: k3s-pc is A (full), agx15 is B (helps) and
      runs the hub. Only A dials, so A's agent needs just two addresses on the Mac.
- [x] examples/testapp/two_clusters.sh: images for amd64 and arm64 built on the PC (never on the Mac), own namespace
      on k3s-pc, tunnel only on the Mac's home address.
- [x] First run (24 Dec 14:52, research/results/hub_20261224-1452.json and two_clusters_20261224-1505): work really
      moves from the home cluster to the lab. 2902680 messages, 364344 done on agx15, 0 lost, 0 twice, 50 to 100 ms
      between the agents. But 98% late, alone and with the hub. All done after 279 s and 244 s.
      Reason: the load was wrong for this pair. Two workers on the PC do 10751/s, 1.5 times that leaves 5375/s
      over, and agx15 did 2219/s with 8 workers. The hub logged that no cluster can take the rest.
- [x] Again with a load that both together can do: hub.py 1.05 (24 Dec 15:46, research/results/hub_20261224-1546.json,
      one run each). 2021400 messages, 239426 done on agx15, 0 lost, 0 twice. Late: 79% alone, 1% with the hub.
      A's queue was gone after about 30 s and stayed empty. Worker-seconds 574 and 1652. Clock of B +0.58 s against
      A, known to 0.69 s only.
- [x] For the first 18 s the hub sent 6580/s to agx15, because it took the PC's worker as the guess for a worker
      that was not measured yet. B needed 80 s to work off that queue. A guess from another cluster is bad when the
      machines differ this much. Now B answers every batch with how long messages wait there. Above half the SLO the
      router of A stops until B has caught up (approved 24 Dec 15:58).
- [x] With that, B got stuck at 3 workers: it never saw more work than it could do. Now ARCHES in B decides for the load
      that the hub wants to send, and a target that can still add workers gets a quarter more than it can do.
- [x] Claude's workspace, B's workers three times slower than A's, 700 msg/s against 350 in A: 0 lost, 0 twice, B 1 -> 8
      (ARCHES), at most about 440 messages waiting in B, one second of work.
- [x] Repeat on the two clusters: hub.py 1.05 (24 Dec 16:21, research/results/hub_20261224-1621.json). 2080980 messages,
      256133 done on agx15, 0 lost, 0 twice. Late: 89% alone, 1% with the hub. At most 1565 messages waited in B,
      8736 in the run before. Worker-seconds 599 and 1493. ARCHES went 1 -> 8 in steps this time.
- [ ] two_clusters.sh down right after the test: saves the logs, closes the tunnel, deletes our parts on k3s-pc. The
      owner allows the connection on this condition.
- [ ] Headscale comes with init/join, as decided.

# The application installs itself in the other cluster (approved 24 Dec 2026)

- [x] The owner of an application allows it in its Consumer: `spec.remote.env` names the variables for queue host, port
      and stream. Without `spec.remote` nothing is copied.
- [x] The home agent sends the pod template to the hub, the hub passes it to the other clusters.
- [x] Those agents answer how many workers would fit. So the hub can count on a cluster without the application.
- [x] When the hub wants work there, the agent creates Deployment and Consumer in its own namespace, one worker first.
      Work leaves the home cluster only when that worker is ready. ARCHES chooses the count from then on.
- [x] No work for 10 minutes and an empty queue: scale to 0. The Deployment stays, with what was learned.
- [x] Not ready after two minutes: stopped, the hub logs why, next try after five minutes.
- [x] Refused, with a message: Secrets, ConfigMaps, volumes, a service account or host access.
- [x] A cluster can name its own image registry (IMAGE_REGISTRY).
- [x] Off by default in the target (INSTALL_APPS). The connection is not authenticated yet: who reaches the hub could
      start any image there.
- [x] Claude's workspace, simulated API server, real Redis and consumers: B empty at first. Installed right after the
      decision, first work about 30 s later, 1 -> 8 (ARCHES), stopped when idle. 131990 sent, 53087 done in B, 0 lost,
      0 twice. A worker that cannot start is given up after two minutes.
- [x] Test: two_clusters.sh up (the application is not in agx15), then hub.py 1.05 (24 Dec 17:08,
      research/results/hub_20261224-1708.json). The agent installed it by itself, 0 -> 8 workers. 2073600 messages, 129705
      done on agx15, 0 lost, 0 twice. But 87% late alone and 88% with the hub:
      1. First work left about 42 s after the start: 11 s until the hub saw the load, 7 s to place the worker, 24 s
         until it was measured and both agents had their orders. 47000 messages waited in A by then, over 4 s of work.
      2. At 100 s B got slow for about 20 s (2100 -> 600 msg/s, 8 workers). The agent took that for its capacity and
         the hub sent only 600/s for the rest of the run, although B's queue was empty.
- [x] Slow moments are forgotten now: workers that do more than was measured raise the measurement, and a full target
      with an empty queue gets a quarter more. Claude's workspace, B slow for 20 s: 143/s right after, 704/s 80 s later,
      0 lost, 0 twice. Before, it stayed low.
- [ ] Why B gets slow for a while, seen twice (in the runs of 24 Dec 13:54 and 17:08): not known. two_clusters.sh now records the slow
      moments of B's Redis (b_redis_latency.txt).
- [x] Repeat hub.py 1.05 (24 Dec 17:45, research/results/hub_20261224-1745.json, one run each). Installed by itself, 0 -> 8.
      2026620 messages, 202664 done on agx15, 0 lost, 0 twice. Late: 86% alone, 33% with the hub. All of A's queue was
      gone after about 100 s and stayed so. Worker-seconds 394 and 1270.
      All late messages come from the time when more than 2 s of work waited in A, from 25 s to 85 s. B did not get slow
      this time and its Redis had no answer over 20 ms, so the fix for slow moments is still untested on real clusters.
- [ ] Open: after a restart of the agent a copy whose home cluster is gone is not stopped. All copies share one Redis,
      so its CPU is counted for each of them.

# Forecast: have the application ready before the work comes (approved 24 Dec 2026, 18:16)

Checked first, offline, no code in the system (research/experiments/forecast_lead.py, results/forecast_lead_20261224.txt):
91 real functions, 2106 overflows. If a copy may wait for nothing in 10% of the time, TimesFM P90 x c warns two minutes
ahead for 66% of them, the best simple rule for 42%. For the 510 overflows of 20% and more: 58% and 50%. In the rare
ones (99% limit, 166 overflows, few functions) the same time yesterday is better: 51% against 39%.

- [x] Python service next to the hub (forecaster/): TimesFM 2.5, P90 of the next 5 minutes, same model as in
      research/forecasting. Tried in Claude's workspace only with random weights (no access to the real ones there):
      about 1 s per application, 1.5 GB of memory, 2.4 GB at the start. Image and real model: first time on agx15.
- [x] The hub keeps the load of each application per minute (1536 minutes), asks once a minute and multiplies by the
      factor per application (90% quantile of real / forecast over the last day, 1 until 6 hours are known).
- [x] Forecast above what the home cluster can do: the target keeps one worker ready. Work only moves when the load is
      there. Claude's workspace, simulated API server, a stand-in for the service, real Redis and consumers: B ready 85 s
      before the overflow, first work 12 s after it was there. 94494 sent, 30412 done in B, 0 lost, 0 twice.
- [x] Service down, not enough history or home capacity never measured: as before.
- [x] First start on agx15 (24 Dec 18:40): the image was built with the real model, but the service could not read
      serve.py (files from this folder are readable by the owner only). Fixed. The model is a plain folder in the
      image now. Tried as the same restricted user in Claude's workspace, with random weights.
- [x] Test on the two clusters (24 Dec 18:58, research/results/forecast_20261224-1858.json, one run each). A real overflow
      from the Azure data, drawn at random (research/experiments/forecast_pick.py, seed 0) from the 11 that fit this pair
      and that the offline forecast sees in time. 2268810 messages per run, 0 lost, 0 twice.
      | | later than 2 s | most waiting in A | B ready | work leaves |
      |---|---|---|---|---|
      | no forecast | 493635 (22%) | 38460 | 26 s after the overflow began | after 39 s |
      | forecast | 17966 (1%) | 12029 | 8 minutes before | after 12 s |
      | always one ready | 33871 (1%) | 12611 | before | after 12 s |
      The forecast on agx12 is the same as the offline one, in 2.8 s with two threads.
- [x] What it costs and catches, offline, as the hub uses it (forecast_cost.py): a copy is ready in 36% of the time instead
      of always. Seen in time: 76% of the 453 overflows of two minutes or more, 53% of the 116 that are at least 15% high.
      A missed overflow should be like the run without a forecast; not tried on the clusters.
- [x] The forecast stays (owner, 24 Dec 2026), as an option. It is as good as one worker always ready when it sees the overflow.
- [ ] For the paper: more overflows, several runs each, `forecast.py missed`.

# init / join / leave: connect the clusters without this Mac (plan shown to the owner 24 Dec 2026)

Headscale runs on a server of the owner that both clusters can reach (24 Dec 2026, 20:17, port 8443, UDP 3478 for the
relay). No account at Tailscale. For tests only: `leave` closes and deletes everything afterwards.

- [x] Way between the clusters (24 Dec 20:29, examples/testapp/network.sh): the lab lets agx15 out on 443, not on 8443. So
      Headscale answers behind the web server of lupiso.com, which passes six paths on to it. The clusters see each other
      from a restricted pod, 70 ms round trip, always through the relay on that server, never directly. Speed not
      measured: the script asked for the proxy under the wrong address (fixed, not repeated).
- [x] `constellation init`, `token`, `join`, `leave` (internal/cli/{setup,init,token,join,leave,identity}.go). `token` is new:
      it signs a certificate for one cluster, so the hub does not need the key of the authority.
- [x] Both sides of every connection show a certificate. Tested: no certificate, one of another authority, one without the
      agent role and a report in the name of another cluster are refused.
- [x] Claude's workspace, simulated API server: all four commands from start to end, objects checked against the types of
      Kubernetes. Not tried: the real network container with its state in a Secret.
- [x] First run on the two clusters (24 Dec 20:47, research/results/joined_20261224-2058): init, token, join and leave
      worked at once, both agents reached the hub through the network. hub.py was no test: it switches the hub off for six
      minutes, and Headscale had deleted the hub's node by then, because the key was ephemeral. 2033640 messages, all done
      in A, 0 lost. Fixed: a normal key, and hub.py stops if not both clusters are connected.
- [x] Second run (24 Dec 21:21, research/results/hub_20261224-2121.json): the hub came back after six minutes off and the
      application was installed on agx15, but no work went there. The test application reads its batch size from the Redis
      of its cluster, and joined.sh did not write it there. The agent could not measure the worker and said so only in the
      status of the Consumer. Fixed; the agent logs it now. 2043900 messages, all done in A, 0 lost.
- [x] Claude's workspace, both agents and the hub with certificates through a proxy with 70 ms round trip, real Redis and
      consumers: 79499 sent, 30596 done in B, 0 lost, 0 twice.
- [x] Third run, all of it through the Headscale server (24 Dec 21:45, research/results/hub_20261224-2145.json, 1.05 times
      what k3s-pc does, one run each). Installed by itself on agx15, 0 -> 8 workers. 2017620 messages, 130373 done on
      agx15, 0 lost, 0 twice. Late: 83% alone, 19% with the hub. Worker-seconds 388 and 1344. The way between the clusters
      carried up to 2200 msg/s, 74 ms round trip. A's queue was gone after 88 s.
- [ ] Then agx15 got slow again: from 2200 to about 600 msg/s with 8 workers, from 90 s to the end, with 500 messages waiting
      there. A's queue grew to 13000, still under 2 s of work. Third time (13:54, 17:08, 21:45; not at 15:46, 16:21, 17:45).
      At 17:08 the way was the SSH tunnel, so it is not the relay. It is not a short moment either, as noted for 17:08: more
      work was tried several times and piled up. It began after 70000 to 80000 messages on agx15, right
      after the 8th worker started (21:45) or about 10 s later (17:08); at 17:45 the same happened without it. Cause unknown. joined.sh did not record the Redis of agx15.
- [x] The nodes and the keys of these tests are gone from the Headscale server (24 Dec 22:05). Do this after every test.
- [ ] The change to the web server of lupiso.com is only in the running container. It is lost when that is created anew.

# Why agx15 gets slow after a while (started 24 Dec 2026, 22:05)

Known so far: at 13:54 the workers waited for Redis, a PING took 8 ms, and Redis used 11% of a core. Redis was on agx13 at
21:45. It waits for the disk after every write (appendfsync always). redis_disk.sh wrote for 45 s without a slow moment.

- [x] examples/testapp/slow.py: agx15 alone, Redis on agx13 and eight workers for 12 minutes (24 Dec 22:10,
      research/results/slow_20261224-2210.json). It is the SSD of agx13. 2240 msg/s all the time, but from 457 s to 470 s only
      600 to 680, with a PING of 9 ms. In exactly these seconds a program that has nothing to do with Redis needed 7 ms
      instead of 0.9 ms for one write on that disk. Nobody else was writing: the disk did 700 writes/s instead of 3400. CPU
      idle, 50 degrees, no rewrite of the AOF, the other three nodes unchanged. What the SSD does then is not known (its own
      housekeeping is likely). The runs of 13:54, 17:08 and 21:45 had the same 600 msg/s: very likely the same cause.
- [x] Without waiting for the disk (appendfsync everysec, 30 s): 6050 msg/s instead of 2280.
- [ ] Not now (owner, 24 Dec 2026: not important). Proposal: only wait for the disk where it matters. A message must be on disk before the home
      cluster deletes it. The acknowledgments of the workers need not: if one is lost, a message is done twice, which can
      happen anyway. So: appendfsync everysec, and the receiver asks Redis to confirm the disk (WAITAOF) before it answers the
      sender. That takes up to a second, so the sender must have several batches on the way at once.

# To do later (owner, 24 Dec 2026, 22:27)

- [ ] Redis with a password (and TLS): the agent connects without one, so an application whose Redis asks for a password does
      not work at all. The Consumer needs a reference to a Secret.
- [ ] Applications that use Secrets or ConfigMaps can go to other clusters. It was closed until the connections are encrypted.
      They are now (init/join).

# `clusters`, `apps` and copies without an owner (started 24 Dec 2026, 22:27)

- [x] `constellation clusters`: which clusters are connected, their free CPU and memory, the round trips.
- [x] `constellation apps`: where each application runs, what it does there, where its work goes. Both ask the hub through the
      API server of its cluster (port 7445, read only), so nothing has to be open to the outside.
- [x] A copy whose home cluster is gone stops also after the agent was restarted, and when the hub stays away: a new agent looks
      for the copies of an earlier one. Without work for 10 minutes it stops them.
- [x] Claude's workspace, both agents and the hub, real Redis and consumers: the numbers of `apps` fit the run (one application,
      2 workers at home, 4 away). A new installer without any offer stopped the copy: 4 -> 0. 79503 sent, 0 lost, 0 twice.
- [ ] Real clusters: joined.sh up prints both tables at the end.

# Product only (owner, 24 Dec 2026, 22:36)

- [x] Archive of the whole folder first: constellation-arsiv-20261224.tar.gz, 1085 files, compared with the originals.
- [x] Removed: research/, paper/, experiment output in tasks/, old test scripts, examples/deepgram, the ArcherGraph files of
      examples/whisper, deploy/testapp.yaml. Older entries above still name them; they are in the archive.
- [x] One end-to-end test remains: examples/testapp (joined.sh, hub.py, app.yaml, consumer/). Tried only against stubs and a
      local Redis so far, not on the real clusters.
- [ ] forward.py, next_compare.py, next_worker.yaml, next_auto.yaml are no longer used by anything. Ask the owner, then remove.
- [ ] A new paper starts from zero, if there is one.
