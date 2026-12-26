# Agent

Install the CRD once per cluster. Run one agent per namespace. Build for the target architecture from the repository root and supply a registry path accessible to the nodes.

```sh
export NS=my-app IMAGE=registry.example.org/constellation-agent:v1
build=$(mktemp -d)
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -ldflags="-s -w" -o "$build/constellation" ./cmd/constellation
mkdir -p "$build/bundles/seed1"
cp bundles/seed1/bundle.json "$build/bundles/seed1/"
docker build --platform linux/arm64 -f deploy/Dockerfile -t "$IMAGE" "$build"
docker push "$IMAGE"
kubectl apply -f deploy/consumer-crd.yaml
kubectl wait --for=condition=Established crd/consumers.constellation.io
kubectl apply -f deploy/cluster-role.yaml
kubectl create clusterrolebinding "constellation-agent-nodes-$NS" --clusterrole=constellation-agent-nodes \
  --serviceaccount="$NS:constellation-agent" --dry-run=client -o yaml | kubectl apply -f -
sed "s|constellation-agent:dev|$IMAGE|" deploy/agent.yaml | kubectl -n "$NS" apply -f -
kubectl -n "$NS" apply -f deploy/consumer-example.yaml
kubectl -n "$NS" get consumers.constellation.io -w
```

Edit the example to match a Deployment and its fixed batch size. Use a trusted Redis endpoint reachable from the agent. Redis supports optional credentials and TLS. Stream mode expects a group consuming from the start with explicit ACKs and reliable lag. Avoid NOACK, group resets and trimming unfinished entries. It infers completions from group entries-read minus pending. It cannot measure oldest unfinished age. Only set dedicatedDeployment for a single Redis pod dedicated to this workload.

The agent lists Consumers every five seconds and samples each workload every second. Three saturated five-second windows yield a median capacity for the observed batch and replica count. Learning can persist indefinitely under light traffic. Suggestions use ARCHES with the fixed policy. Observe mode leaves replica counts unchanged. Explicitly configured forwarding operates independently of scaling mode.

Status is published on transitions and otherwise once per minute. Kubernetes persists confirmed capacity cells in status.checkpoint. Changes to Consumer generation or Deployment revision invalidate the saved table. Partial samples, Redis cost history and policy history start fresh. Deleting the Consumer removes its checkpoint. Check lastUpdated for stale data if the agent is unavailable.

## RabbitMQ

Use the updated CRD and agent image above. Substitute [the RabbitMQ example](consumer-rabbitmq-example.yaml)
for the Redis example. Point it at one existing queue served exclusively by the selected Deployment.
Use explicit acknowledgments after processing and set the worker's actual fixed batch size.
The agent reads the [management HTTP API](https://www.rabbitmq.com/docs/http-api-reference)
with queue statistics enabled. Workers keep their existing AMQP connection.

1. Set `queue.address` to the management host and port. The example uses HTTPS on 15671.
   For an isolated HTTP test endpoint use 15672 and `tls: false`, which sends credentials in clear text.
2. Create the Secret in the Consumer namespace with keys `username` and `password` for an account
   allowed to inspect this queue. Include `ca.crt` for a private CA. Set `name` and the unescaped
   `vhost` (defaults to `/`).
3. Start in Observe mode. Check incoming, completed and backlog values against the broker under load.
   For Auto, apply `kubectl -n "$NS" apply -f deploy/auto-role.yaml` and change the Consumer mode to `Auto`.

The agent computes rates from changes in publish and ack counters over five seconds.
Ready messages indicate waiting work. Backlog also includes unacknowledged deliveries.
A recorded no-ack delivery makes the queue ineligible while that counter is nonzero.
Oldest age is unavailable. Management statistics can refresh more slowly than the one-second polling
interval, causing uneven capacity estimates. Check the [statistics interval](https://www.rabbitmq.com/docs/management)
and evaluate recommendations under representative load before enabling Auto.

### RabbitMQ transfer

Each agent connects only to its own AMQP broker. Existing agent connections carry the
messages over a separate gRPC service on port 7443. Use current agents and CRDs on both sides.
Joined clusters use the existing mTLS connection and enable the receiver on join. For existing
installations set `RECEIVE_RABBITMQ=true` on the target agent and ensure port 7443 is reachable.
Manual installations without agent certificates require an isolated trusted network.
RabbitMQ-only receivers can leave `RECEIVE_REDIS` unset.

1. Provision durable queues and worker Deployments on both clusters. Use a separate queue for each
   source application on the target. Each side needs its own local Secret with management access
   plus AMQP access for the same virtual host. The sender needs to read the home queue. The receiver
   must be able to inspect the target queue and publish through the default exchange.
   Both connections use `queue.tls` and the same Secret. Point `amqpAddress` at the AMQP listener
   of the broker monitored by `address`. For TLS the example uses 5671 and 15671.
2. Adapt [the target Consumer](rabbitmq-target-example.yaml) and apply it first.
   `queue.sourceApp` is the home Consumer's namespace/name. Exactly one receiver must match.
   A helper cannot forward incoming work. RabbitMQ has no automatic worker installation.
3. Apply [the home Consumer](rabbitmq-home-example.yaml). With a hub, setting `amqpAddress`
   enables hub routing even in Observe mode. Omit it for local observation only.
   Without a hub, set `spec.forward.address` to the target agent and choose a rate on the home cluster.

```sh
kubectl -n shop patch consumers.constellation.io orders --type merge -p '{"spec":{"forward":{"address":"TARGET:7443"}}}'
kubectl -n shop annotate --overwrite consumers.constellation.io orders constellation.io/forward-per-second=10
kubectl -n shop get consumers.constellation.io orders -o yaml
# Stop manual transfers
kubectl -n shop annotate --overwrite consumers.constellation.io orders constellation.io/forward-per-second=0
```

Compare `status.forwardedMsgPerSec` at home with arrivals on the helper. The sender pulls only
ready messages. High worker prefetch can leave no messages available to transfer.
Local completions exclude transfer acknowledgments over each measurement window. Management
refresh delays can skew individual windows. Check both queue depths and application message IDs
after draining before increasing the rate.

The receiver publishes with mandatory routing and waits for every publisher confirmation.
Failure closes the source connection and unacknowledged messages return to the queue subject to
broker delivery limits, expiry and dead-letter policies. Use persistent messages and idempotent
workers. Partial delivery or a lost confirmation can duplicate messages. Order can change.
Body, headers and AMQP properties are copied. The destination uses its own routing key.
Per-message expiration starts again on republish. Broker-specific user IDs or reply queues may
not work across clusters. Avoid workloads that rely on these features.

### RabbitMQ CPU profiling

Set `queue.dedicatedPod` to the exact name of a ready, single-container RabbitMQ pod in the
Consumer namespace, for example a StatefulSet replica named `rabbitmq-0`. Use a broker dedicated
to this workload. Omit the field for shared or multi-node brokers. The existing profiler DaemonSet
on that node reads the pod cgroup CPU counter and the queue ACK counter every ten seconds.
Pod changes, restarts, counter resets and long gaps invalidate the window.

Inspect `status.brokerCPU` for average cores used, CPU limit, ACK count, microseconds per ACK
and an estimated maximum ACK rate based on the configured CPU limit. The limit is zero when
unspecified. Idle windows omit per-ACK cost and unlimited pods omit the rate estimate.
The estimate includes broker overhead and transfer ACKs. It is diagnostic and does not change
ARCHES decisions. Check `at` and `generation` for freshness. The agent considers reports older
than 30 seconds stale.

### Local RabbitMQ integration test

With two disposable local brokers using guest credentials and distinct loopback ports,
run the following command. The test creates temporary queues, verifies recovery after a
missing destination and checks binary messages and headers through an in-process gRPC link.

```sh
TEST_RABBIT_HOME=127.0.0.1:5672 TEST_RABBIT_TARGET=127.0.0.1:5673 go test -race -count=1 ./internal/transfer -run Rabbit
```

## What happens after applying a Consumer

The install manifest runs one Observe Deployment and a Linux profiler DaemonSet
per namespace. Only the operator installs them. An application owner applies
one Consumer, as in consumer-example.yaml. No manual cost command, ConfigMap,
probe image, payload inspection, synthetic traffic, pod exec or application
change is required. The former one-shot `agent profile NAME` and lab traffic
flags have been replaced by the DaemonSet's `agent profile` process.

The profiler needs a read-only hostPath at /sys/fs/cgroup. This exposes host
resource metadata to the profiler, so review namespace admission rules before
installation. The process runs as non-root and reads the selected pod's CPU
time from cgroup v1 or v2. Both systemd and cgroupfs layouts are supported.
The profiler has no node API access. Neither process has scale permission or
needs an external database. Both can update Consumer status in this namespace.
The agent can also list nodes and pods in the whole cluster if
cluster-role.yaml is bound to it. Only status.nextWorker needs that.

Profiling starts at the existing replica count. The agent never requests a
replica change. It needs a stable placement and ten seconds of positive
group lag with completed work. Idle groups stay in learning.

For multiple pods, each collector sums CPU time for all local pods. Redis
TIME synchronizes ten-second windows every twenty seconds. Both endpoints
must agree within 250 ms. Missing nodes, restarts or mixed windows invalidate
the sample. The group ACK delta, Redis CPU and command deltas come from one
collector only. An exclusive GPU is counted once per host. With shared Redis
the collector still measures the workload without assuming a Redis budget.

`status.fleetProfile.measurement` contains the placement, observed message
rate, CPU cost and estimated cycles per message. Group cycle time is elapsed
time per completion. Worker time is that value times the replica count.
Neither is an individual job latency measurement. The fit assumes serial,
comparable jobs. It estimates one common residual delay from total throughput
and measured RTT differences. Per-pod waiting times are not identifiable
from the group counters. A fit that cannot explain the rate retains the
measured costs without inventing placement estimates.

Through eight replicas the solver uses its exact queue recurrence. Larger
placements use a proportional queue approximation to avoid enumerating
subsets. ARCHES recommendations remain bounded by the policy bundle. Above
that range the agent reports measured capacity but omits recommendations.
The single-host diagnostic CLI can also sum multiple local pods. Use the
DaemonSet for deployments spanning nodes.

- `status.profileState` shows WaitingForCollector, WaitingForBusyWorkers,
  CostOnly, Partial, Fitted, Ready or Imported. Fitted means the model used the current measurements. A transfer to another placement may produce a forecast before a fresh fit. Inspect profileMessage and
  nodeSamples for details. The profile and reference live in Consumer status.
- `status.costPerMessage` holds elapsed and CPU milliseconds per completion.
  CPU includes all containers in the pod. For an exclusive Jetson GPU with
  readable /sys/devices/gpu.0/load, set spec.exclusiveJetsonGPU to true.
  This adds sampled GPU busy time and disables CPU-based placement transfer.
- For a single pod, `status.learned.sample.nextCost` is the change-aware prediction for the
  next interval. The worker reference uses the latest accepted measurement.
  Collectors refresh hardware samples every minute and during busy single-pod
  measurements. Samples older than two minutes are excluded.
- `status.capacityMsgPerSec` is the measured rate. `status.forecastMsgPerSec`
  is a model estimate for the current placement. On the reference pod this
  reuses its own measurement. It is not an independent validation score.
  The estimate is diagnostic and does not change the scaling policy.

For a placement profile, set queue.dedicatedDeployment to a single Redis
Deployment in this namespace serving the specified endpoint and only this
workload. Remove that field for shared or external Redis. In that case the
agent still learns costs and throughput but cannot isolate Redis CPU demand.
Collectors need PING and group metadata. Dedicated mode adds INFO CPU and
INFO COMMANDSTATS. The main thread CPU delta includes producer traffic.
XREADGROUP and XACK calls per completion approximate serialized round trips.
Pipelines, additional commands or other groups can bias this estimate.

The model uses a passive CPU frequency snapshot from Linux cpufreq and median
Redis PING time per node. A missing clock, an invalid service budget or a
delay below Redis service prevents transfer to that node. The solver uses
compatible costs from the learned components below and caps the rate
by the Redis quota. Changing the Consumer generation, Deployment revision,
batch, Redis pod, Redis node or CPU quota invalidates the reference.
A matching optional constellation-profiles ConfigMap can supply a fallback
for CPU workloads. It is unnecessary for automatic operation.

## Local passive cost measurement

For manual diagnostics, run the Linux binary on the host of all steady workers with a readable pod cgroup and kubeconfig. It uses no pod exec, stream
entries, transcripts, audio or message sizes. The in-cluster Observe controller
uses the same queue counters. The optional CLI prints samples to stdout. The DaemonSet runs the same measurement code automatically.

```sh
constellation agent cost --namespace constellation-test --deployment testconsumer \
  --stream testapp --group workers --redis "$ADDRESS" --stream-batch 0
constellation agent cost --namespace constellation-whisper --deployment whisper \
  --stream speech-tr --group whisper --redis "$ADDRESS" --stream-batch 1 --gpu
```

Set COST_REDIS_USER and COST_REDIS_PASSWORD when needed. For explicit ACK
groups the only data command needed is XINFO GROUPS in a transaction.
TestApp additionally uses XLEN and HGET on its control and ACK counters.
No oldest-message age is read. The separate optional dedicated Redis CPU
accounting in Observe uses INFO CPU. Never grant stream entry access to
the observer just to collect metrics.

The cost learner samples CPU policy frequencies and optional Jetson gpu.0
device load every 100 ms. Use --gpu only when the GPU is exclusive. It
integrates busy time across the node. It cannot attribute other GPU clients.
CPU core time is pod-wide. Each 10 s window requires positive lag at each
one-second check and at least one completion. Cycle time is wall time per
completion, including I/O. CPU and GPU can overlap. Do not sum them.

The first accepted window initializes the estimate. Subsequent JSON lines
pair the previous estimate with actual costs. Each metric uses scalar RLS
with a constant feature, equal interval weights and configurable exponential
forgetting. The default --half-life 2 halves old evidence every two accepted
windows. This tuning choice is independent of application costs. Short windows
can cross a request boundary, especially for slow inference. Idle windows
do not teach the model. The command resets on worker or batch changes.

### Detecting changes in agent cost

After at least three accepted windows, the local learner compares both CPU
and cycle cost with their respective running means since the last reset.
Both must move in the same direction beyond --change-sigma sample standard
deviations (default 3) and a one-ACK quantization allowance. This is a
tunable heuristic, not a significance guarantee. Both costs share the
same denominator. A simultaneous transient can trigger a false reset and
a GPU-only change with no CPU shift can go undetected.

The JSON forecast and baseline are captured before measurement. Baseline
is ordinary RLS with the same half-life. A true change field means the
current sample reseeds the next prediction only. The first accepted window
has no forecast. Placement and batch changes clear both models.

### Optional rolling ACK window

Pass --target-acks 10 to agent cost to add count_forecast to each paired
prediction. Before each new ten-second interval, the estimator walks back
through the most recent contiguous one-second samples until it has at least
the requested completions. It preserves whole samples, including time spent
in zero-completion seconds, and divides the total CPU, GPU and elapsed times
by total ACKs. It never uses the interval it is predicting. A single second
may include more than the target. The target is configurable, not a fitted
property of the workload.

--max-window-seconds bounds the sample count (default 30). Short history
with some completions produces reached=false. With no completions there is
no estimate. Unsaturated or invalid intervals and worker or batch changes
clear history. Reporting and scoring remain on ten-second boundaries.
The rolling estimate is independent of the two RLS predictors. Default
--target-acks 0 preserves the original behavior.

## Learned components

Apply the updated CRD before installing the agent. Consumer status.profileHistory
stores application cycles per completion, per-host effective wait excluding
Redis CPU service and modeled queue time, and Redis service per completion.
Costs are weighted by acknowledged messages. The clock comes from the most
recent compatible fit. Effective wait includes client and scheduling delays.
It is inferred from the throughput fit and PING differences, not directly
measured command latency. No TestApp command multiplier is hardcoded.

Application CPU cost, path delay and Redis service each have separate histories.
Local means all workers share the Redis node, remote means none do, and mixed
means some do. The agent stores CPU cycles per message in
`status.profileHistory.components.cyclesByLayout`. Until a layout has CPU
samples, the agent uses the pooled `cyclesPerMessage` value. This also
supports checkpoints created before the upgrade. The last fitted layout
supplies fallback paths for an unseen layout. Check
selectedLayout when a component forecast is used. A revision, generation,
batch, Redis identity, node or budget change invalidates this history.

## Next worker

`status.nextWorker` answers whether one more worker is needed and on which node it is
forecast to add the most throughput. Its plan sets `recommendedReplicas` when it can, see below.
It is advice only: the agent scales nothing, and a replica count does not make Kubernetes use the
planned nodes.

```sh
kubectl -n "$NS" get consumers.constellation.io "$NAME" -o jsonpath='{.status.nextWorker}'
```

- `requiredMsgPerSec` is what the ARCHES capacity floor asks for: the incoming rate plus
  10%, and the backlog drained within 60 seconds.
- `currentMsgPerSec` is Measured when exactly these pods completed three windows at their limit: at
  least one more batch per worker and 100 ms of work waited all the time, or when messages are waiting right now: then it is the current completion rate.
  Otherwise it is the Model estimate for the current placement. All gains use the
  same reference. `needed` is true if it is below the required rate.
- Each entry of `candidates` is the current placement plus one worker on that node.
  `source` names the history behind the forecast. A fallback comes from another layout and
  is less certain. `skipped` says why a node has no forecast. Unknown capacity is not zero.
- Rates of placements at their limit are kept in `status.profileHistory.measured` and used for later
  plans. While workers keep up on nodes that were never measured, the plan adds none.
- `bestNode` is the highest forecast with a positive gain. `deficitMsgPerSec` is what is
  still missing with it. Do not multiply one gain by several workers. Each addition changes
  the layout and the load on Redis.
- `plan` adds workers one at a time on the best node, evaluates the whole placement again after
  each and stops when the required rate is met. `replicas` includes the current workers and
  `nodes` has one entry per worker. It removes workers only if the smaller placement was measured
  and would have met the highest required rate of the last 60 seconds. If the best node leads
  to a kind of layout that was never measured, the plan stops there with `meetsRequired: false`:
  such a forecast can choose a node but is too uncertain to count workers.
- Fit checks readiness, cordons, taints, nodeSelector, the pod limit and CPU, memory and
  nvidia.com/gpu requests of one more pod. Hard rules that were not checked appear in
  `unverifiedConstraints`. Namespace quotas and defaults added at admission are not checked.

`recommendedReplicas` is the plan's count if the plan meets the required rate
(`recommendationSource: Plan`). Otherwise it is `archesReplicas`, or the plan's count if that is
larger. `archesReplicas` is the larger of `expertReplicas` (the PPO or decision tree proposal) and
`floorReplicas` (the capacity floor), within the Consumer's limits. A planned count is only
enough on the planned nodes. If Kubernetes places a worker elsewhere, the next plan starts from there.

State is Skipped while scaling, when messages wait but none complete, beyond the policy range, for exclusive GPUs and without
`dedicatedDeployment`. At maxReplicas there are no candidates, only a plan. The cluster is listed at most every 30 seconds per Consumer
and right after a placement change. The listing has one second to finish so that it does
not disturb the queue samples.

## Auto mode

With `spec.mode: Auto` the agent applies `recommendedReplicas` itself. Observe stays the default and
never writes to a workload. Auto needs write permissions in the namespace:

```sh
kubectl -n "$NS" apply -f deploy/auto-role.yaml
```

- Leave `replicas` out of the Deployment manifest and do not use HPA or KEDA on it. The agent owns the
  count between `minReplicas` and `maxReplicas`. Setting it to 0 by hand pauses the Consumer.
- It scales only while all workers are ready, after a full measurement window at that count.
  `status.lastScale` shows the last change.
- `schedulerName: constellation` in the pod template lets the agent place the workers on the planned
  nodes. New pods wait for the agent, also when it is down. Pods with hard scheduling rules that it cannot
  check are refused with a message. Without the field Kubernetes places the workers, and the next plan
  starts from there.
- Workers that the plan drops are removed first.
- Workers that are not ready after two minutes are removed again, and none is added for five minutes.

## Work from another cluster

Part of a queue can be processed in another cluster. The hub decides how much (next section). Without a hub
the rate is set by hand.

In the target cluster, install the agent, then:

```sh
kubectl -n "$NS" apply -f deploy/receiver.yaml
kubectl -n "$NS" set env deploy/constellation-agent RECEIVE_REDIS=constellation-redis:6379
```

Deploy the application there with `REDIS_HOST=constellation-redis` and the stream
`constellation:<home namespace>/<home Consumer>`, and add a Consumer for it. The agent refuses work for a
stream that no Consumer reads.

In the home cluster, point the Consumer at that agent and set the rate:

```sh
kubectl -n "$NS" patch consumers.constellation.io "$NAME" --type merge -p '{"spec":{"forward":{"address":"HOST:7443"}}}'
kubectl -n "$NS" annotate --overwrite consumers.constellation.io "$NAME" constellation.io/forward-per-second=1000
```

- With a hub, leave both out: `spec.forward` and the annotation are ignored.
- The router joins the application's consumer group and takes at most that many messages per second. If the
  local workers empty the queue first, fewer leave. Consumers and producers stay unchanged.
- A message leaves the home queue only after the target has written it to disk. If the target does not
  answer for 5 seconds, the messages go back to the home queue and nothing more is taken until it does.
- Delivery is at least once. A batch that is sent again is recognised for an hour. After a crash of the agent
  or a long unclear answer, a message can be processed twice, so processing must be idempotent.
- Forwarded messages carry the field `t0`, the time they first entered a queue in Unix milliseconds. They are
  never forwarded again.
- `status.forwardedMsgPerSec` shows what leaves. ARCHES does not count it as load of this cluster.
- Set up by hand as here, the connection is open: use it only inside a private network. `constellation join` (last
  section) encrypts it.
- `constellation-redis` keeps its data as long as its pod exists. Deleting the pod loses waiting messages.

## Hub

The hub decides how much of each application's work goes to which cluster. Install it once, in one of the
clusters, where all agents can reach port 7444:

```sh
kubectl -n "$NS" apply -f deploy/hub.yaml
```

Tell every agent where the hub is and what its cluster is called. `ADDRESS` is where the other clusters reach
this agent. Leave it out if the cluster takes no work from others.

```sh
kubectl -n "$NS" set env deploy/constellation-agent HUB=HOST:7444 CLUSTER=edge-1 ADDRESS=HOST:7443
```

- Every round (`--round`, 10 s) the agents report load, backlog, measured capacity, free space and the latency
  to the other agents. The hub answers with the rates for the routers.
- Work stays at home as long as the home cluster can do it, also if it first has to add workers. Only the rest
  leaves, for the cluster where it needs the least additional CPU or memory. Applications with the shortest
  SLO come first. A cluster that is too far away or too slow for the SLO is not used.
- The hub does not choose worker counts. Each cluster does that itself, as described under Auto mode, for the
  load that the hub wants to send there.
- While a target can still add workers, it gets a quarter more than its ready ones can do, so that it sees the
  need. If they were never measured, the hub takes the slowest known worker of the application as a guess.
- A wrong guess does no harm for long: the target tells the router how long messages wait there. Above half the
  SLO nothing more leaves until it has caught up. That also holds when its workers become slow or stop.
- What no cluster can take stays in the home queue. The hub logs it.
- Without the hub the routers go on with the last rates for a minute. Then every cluster works alone.
- The target needs the application's Deployment and Consumer, as in the section before, or it installs them
  itself (next section).
- Set up with `constellation init` and `join` (last section), all connections are encrypted and both sides show a
  certificate. Set up by hand as here they are open: only inside one private network.

### Forecast (optional)

Until an application runs in another cluster, work cannot go there. With a forecast that cluster gets ready before
the load comes. Work itself still leaves only when the load is there.

```bash
docker build -t <registry>/constellation-forecaster:v1 forecaster
```

Set this image in `deploy/forecaster.yaml`, apply it next to the hub and start the hub with
`--forecaster=http://constellation-forecaster:8080`. The image holds PyTorch and the model (TimesFM 2.5), so it is
large, and the service needs about 2.5 GB of memory. It needs no internet, GPU or training.

- The hub counts the messages of each application per minute, for a bit more than a day, in memory. After a restart
  it begins anew, unless `--history` gives it a file.
- From one hour of history on it asks once a minute for the 90% quantile of the next five minutes. It multiplies this
  by a factor per application, so that the forecast would have covered the real peak in 90% of the last day. The
  factor is 1 until six hours are known.
- If the home cluster cannot do that, not even with more workers, the cheapest cluster keeps one worker ready. After
  ten minutes without need it stops.
- A home cluster that was never busy has no measured capacity. The hub then assumes that it keeps up.
- Without the service everything works as before. The hub logs the problem.

## Applications that install themselves in other clusters

The owner of an application allows it in its Consumer and names the variables that tell the workers where the
queue is. `port` is optional, `maxReplicas` holds for each of the other clusters (default 8).

```yaml
spec:
  remote:
    env: {host: REDIS_HOST, port: REDIS_PORT, stream: STREAM}
```

The owner of a cluster allows its agent to install applications of others:

```sh
kubectl -n "$NS" apply -f deploy/auto-role.yaml -f deploy/install-role.yaml
kubectl -n "$NS" set env deploy/constellation-agent INSTALL_APPS=true
```

Whoever reaches the hub can then start any image in that cluster. Do this only in a private network until the
connections are authenticated.

- When the hub wants work there, the agent creates the Deployment with one worker, and a Consumer. The first work
  leaves the home cluster when that worker is ready and was observed for a few seconds. Then ARCHES chooses the count.
- The copy gets the pod spec of the home cluster with the queue of this cluster. When the original changes, the
  copy follows.
- Without work for 10 minutes the copy is scaled to 0. It stays installed with everything it learned.
- A copy that does not start within two minutes is stopped and tried again after five. The hub logs the reason.
- Applications with Secrets, ConfigMaps, volumes other than emptyDir, a service account, pull secrets, access to the
  host or an exclusive GPU are not copied. The hub logs why. Variables with plain values are sent as they are,
  so keep passwords out of them.
- `IMAGE_REGISTRY=HOST:PORT` lets a cluster take the same images from its own registry. Images must exist for its
  architecture.
- A Deployment that somebody else installed for the same stream is left alone.

## Connecting clusters: init, token, join, leave

These commands install all of the above. The clusters do not have to reach each other. All of them must reach a
[Headscale](https://headscale.net) server by HTTPS, best on port 443: some networks let nothing else out. They work
with your kubeconfig, like kubectl (`--context`).

```bash
export HEADSCALE_KEY=<pre-auth key of the Headscale server>
constellation --context <hub cluster> init --headscale https://headscale.example.com --image <registry>/constellation-agent:v1
constellation --context <hub cluster> token --name edge-1 --out edge-1.token
constellation --context edge-1 join --token-file edge-1.token --image <registry>/constellation-agent:v1 --install-apps
rm edge-1.token
```

- The hub's cluster can join too, with a token of its own.
- `constellation clusters` and `constellation apps`, both for the hub's cluster, show what the hub knows: connected
  clusters with their free space and round trips, and where the work of each application is done. They ask through the
  API server of that cluster. The port behind it (7445) is not encrypted and only answers questions.
- `--namespace` is where the parts go (default `constellation-system`). The agent looks after the Consumers of its own
  namespace, so for `join` it is the namespace of the application.
- `--registry` takes all images from there, for nodes that do not reach Docker Hub: Constellation, `redis:7` and
  `tailscale/tailscale:stable`.
- Next to the hub and next to each agent runs one container that joins the network, without rights on the node. Its
  identity is in the Secret `<name>-network`, so the key is only needed for the first start. The key must not be
  ephemeral: Headscale deletes such a node when it is off for a few minutes, and it cannot come back.
- `init` creates a certificate authority (Secret `constellation-ca`). `token` signs a certificate for one cluster. The hub
  and the agents refuse everybody else, and a cluster cannot report in the name of another one. Certificates are valid
  for a year. For a new one, repeat `token` and `join`.
- The token file is secret. It holds the key of the certificate and the Headscale key.
- `leave` waits until the work of other clusters is done and removes what `init` and `join` installed; `--hub` also the
  hub. The namespace, your applications and their Consumers stay. The certificate of a cluster that left stays valid, so
  also delete its node on the Headscale server.
