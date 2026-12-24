# Saturated throughput forecasts

The online ARCHES controller accepts optional profiles in `arches.Options.Profiles`
and optional interval accounting in `arches.Metrics.Redis`. It keeps measured
cells separate from `ForecastCapacity`. The online floor uses forecasts for
unmeasured scale-up candidates when current capacity is insufficient. It does
not infer scale-down from forecasts. The expert can still request more pods.

## Read-only observation

Run from the repository root with a dedicated, single-container Redis deployment
and an existing port forward to that same instance. The deployment and consumer
must share a namespace. Redis INFO counters cover all clients on this instance.
The caller is responsible for matching the endpoint to the deployment.

```sh
go run ./cmd/constellation observe --context agx15 --namespace constellation-test \
  --redis 127.0.0.1:16379 --redis-deployment redis --rounds 4
```

The observer reads the pod CPU limit (at most one main-thread core) and
differences Redis main-thread CPU counters over stable, backlogged windows.
An interval's total CPU time includes the producer. Keep unrelated workloads
off this Redis instance. Without the deployment flag the observer skips this
accounting. With neither profiles nor Redis accounting, the measured table
and existing cold-start rules apply.

For each batch the estimator fits microseconds per ACK as alpha + beta / pods.
It uses one ACK-weighted observation per replica count, replacing a stage on
revisit. The ratio between target and current costs adjusts the latest measured
cost. Until two counts are available or if the fit is invalid, the cost stays
unchanged. A new process, quota or set of consumer nodes resets observations.
The state lives in memory. Forecasts are limited to the policy bundle's pod range.

## Optional profiles

Use `--capacity-profiles PATH` for JSON keyed by batch size. See
[fixed-placement.example.json](fixed-placement.example.json): 200 units of work per message,
batch 5, agx12 at a fixed clock. Its values are specific to that case.
A worker's CPU time is measured at its reference MHz. Its delay includes
uncontended Redis service. The curve maps increasing busy percentages to
nondecreasing MHz. A one-point curve models a fixed clock.

The queue solver supports up to eight worker classes. Each prefix of the
zero-based order describes the assumed placement at that replica count.
This file does not schedule pods. Supply a profile matching the deployment.
The model solves the CPU duty cycle and shared Redis queue for each prefix.
With live accounting it also caps that rate by the Redis CPU budget divided
by forecast CPU demand. Without a profile, the scale-up fallback assumes
linear worker scaling before applying the Redis cap.

## Automatic profiles for Redis Streams

Apply the [agent install and Consumer YAML](../../deploy/README.md).
The DaemonSet shares its measurement code with agent cost and records
per-node samples in the Consumer status. Default operation is passive.

## Optional operator hardware sweep

The observe CLI can also combine a current DaemonSet reference with
a separate hardware sweep. It needs permission to list Consumers.

Build the CLI for the operator's machine and both tools for each Linux
architecture in the target cluster. For example, from the project root:

```sh
mkdir -p bin/arm64
for tool in node-collector node-characterize; do
  CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "bin/arm64/$tool" "./cmd/$tool"
done
go build -o bin/constellation ./cmd/constellation
```

With a port forward to the dedicated test Redis, run:

```sh
bin/constellation observe --context agx15 --namespace constellation-test \
  --redis 127.0.0.1:16379 --redis-service redis:6379 --redis-deployment redis \
  --stream-batch 5 --auto-profile --characterize --probe-image "$PROBE_IMAGE"
```

Choose a trusted Linux image with sh, sleep, chmod, cat, taskset, Python 3,
redis-py, and an executable, writable /tmp. The CLI uses kubectl from PATH
with the selected context and namespace. This mode creates and deletes short-lived
probe pods, reads nodes and pods, and uses pods/exec. It never scales the app.
The service and forwarded address must refer to the same Redis. Use a single
group, a single dedicated Redis pod and a serial worker. Set --stream-batch 0 for the legacy atomic-delete lab counters.

On startup the CLI discovers ready, schedulable Linux nodes and runs
node-collector once per node. With --characterize it also runs the bounded
two-pass CPU sweep on one allowed CPU per node. Without this flag the curve
is only a passive frequency snapshot. A probe that cannot run fails discovery.
No host settings are changed. Each node measures median Redis PING latency.

For each batch the CLI waits for a matching reference from the namespace
profiler. It checks the Deployment, Redis address, stream, group, revision,
pod identity and budget, then transfers work using the dedicated Redis
stream command counts. The measurement requires a saturated interval.

The observe CLI installs the matching profile when all replicas run on one node.
The forecast assumes the next replica will run there too. Mixed placements
fall back to the existing online path. The inference does not pin replicas.

## Redis Streams without TestApp counters

For a fixed application batch, pass `observe --stream-batch 5` with the deployment,
stream, group and Redis endpoint. This mode uses transactional XINFO GROUPS snapshots.
It infers group completion deltas from entries added minus lag minus pending.
Requires Redis 7+, explicit acknowledgments, a stable group and no removal of
unfinished entries. NOACK, group resets and consumer deletion can invalidate
the estimate. Unknown lag is an error. The oldest waiting age is unavailable.
Treat printed policy decisions as diagnostics.

The CPU-weighted pod estimator in shares.go is experimental. It allocates
observed throughput, not the marginal effect of adding a replica. It does
not drive the ARCHES floor.
