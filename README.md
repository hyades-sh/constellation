# Constellation

Your workers take messages from a queue. Sometimes more messages arrive than one Kubernetes cluster can handle, while
other clusters have free space. Constellation sends the part that is too much to them. The goal: every
message is done in time, with as few workers as possible.

## What you get

You install it once and tell it which application to look after. From then on:

- **The right number of workers.** Not too few, so messages do not wait. Not too many, so nothing is wasted. You do not
  set the number any more.
- **Help from other clusters.** When one cluster is full, the rest of its work is done in others. When the load falls, nothing
  is sent any more and the helpers stop after ten minutes without work.
- **A view of it all.** `constellation apps` shows who does what in the terminal, and `constellation ui` opens an
  embedded read-only Web UI showing live cluster topology, cross-cluster flows, why an app is overflowing, and per-node
  real hardware utilization (CPU, RAM, and GPU):

```
my-app/orders: 1500 messages/s arrive in cluster-1
  CLUSTER    WORKERS  DOES   CAN DO  WAITING  SENT THERE
  cluster-1  2        910/s  1000/s  40       -
  cluster-2  4        590/s  700/s   5        590/s
```

In this example 1500 messages arrive every second in `cluster-1`. It can do 1000 and keeps a tenth of that free as a
reserve. `cluster-2` does the rest.

You do not change your producers or your workers, and there is no training and no test load.

### Does it work?

One run each on two real clusters in different places. `cluster-1`, a PC, got 5% more than it can do. `cluster-2`, four
Jetsons, helped. About 2 million messages in three minutes. "Late" means later than 2 seconds.

| | Late without help | Late with help | Lost |
|---|---|---|---|
| Application already running in `cluster-2`, SSH tunnel | 89% | 1% | 0 |
| Application had to be installed first, over Headscale | 83% | 19% | 0 |

Starting the application in the other cluster takes time, and messages are late until it runs. The optional forecast
starts it earlier. Help also costs workers: in the second run 1344 worker-seconds instead of 388.

GPU workers were also tested on real Jetson clusters (Xavier and Orin): the agent learned per-GPU-model throughput from
completion intervals, forecast a 3-GPU heterogeneous placement within 4% of actual throughput, and overflowed GPU work
from a single-GPU home Jetson to a four-Jetson lab cluster over Headscale (auto-installing and scaling to all four GPUs).

On 27 Dec 2026, a real PyTorch CUDA FP16 matmul workload (`60 × 4096×4096` per job) was run on a desktop RTX 4070 in
`k3s-pc` (`maxReplicas: 4`, `15s` SLO, no artificial pod cap) overflowing over Headscale + mTLS (69 ms RTT) to Jetson
Orin and Xavier GPUs in `agx15`: at 10.4 jobs/s incoming, the RTX 4070 saturated at ~7.35 jobs/s (84–100% live GPU load
via `nvidia-smi`, `0 fits`) and the hub routed ~3.67 jobs/s to `agx15` (3 CUDA workers hitting up to 100% live GPU load
via `/sys/devices/gpu.0/load`), completing all 10.4 jobs/s.

#### Redis Streams and RabbitMQ (two real clusters, 26 Dec 2026)

Paired workload on `k3s-pc` (amd64 home) and `agx15` (arm64 Jetson helper): 14,400 messages per run at 240 msg/s
(256-byte payload, 5 ms work per message, 2 s SLO). Every run had **0 missing and 0 duplicate messages**.

| Experiment | Broker | Mode / Link | Home / Helper | Over 2 s | p95 (ms) | Broker CPU home / helper (s) |
|---|---|---|---:|---:|---:|---:|
| Home alone (1 worker) | Redis | Observe | 14,400 / 0 | 90.1% | 18,629 | — |
| Home alone (1 worker) | RabbitMQ | Observe | 14,400 / 0 | 91.4% | 20,691 | — |
| Fixed 100/s forwarding (2-run mean) | Redis | Observe | 10,749 / 3,652 | 0.0% | 118 | 1.40 / 1.54 |
| Fixed 100/s forwarding (2-run mean) | RabbitMQ | Observe | 10,404 / 3,996 | 0.0% | 134 | 4.77 / 4.41 |
| Auto + Hub, open home (`maxReplicas: 4`) | Redis | Auto, local scale `1→2` | 14,400 / 0 | 0.0% | 496 | 1.64 / 0.55 |
| Auto + Hub, open home (`maxReplicas: 4`) | RabbitMQ | Auto, local scale `1→2` | 14,400 / 0 | 0.0% | 1,189 | 5.19 / 0.59 |
| Auto + Hub, home capped at 1 (`--round=5s`, warm) | Redis | Headscale + mTLS (70 ms RTT) | 11,182 / 3,218 | 8.6% | 2,146 | — |
| Auto + Hub, home capped at 1 (`--round=5s`, warm) | RabbitMQ | Headscale + mTLS (70 ms RTT) | 11,264 / 3,136 | 0.0% | 1,556 | — |
| Auto + Hub, home capped at 1 (`--round=10s`) | Redis | Headscale + mTLS (70 ms RTT) | 11,171 / 3,229 | 24.7% | 2,840 | — |
| Auto + Hub, home capped at 1 (`--round=10s`, cold) | RabbitMQ | Headscale + mTLS (70 ms RTT) | 11,288 / 3,112 | 53.3% | 4,581 | — |

Key observations:

- **Broker CPU:** Redis used roughly one third as much broker CPU as RabbitMQ under the same workload.
- **Hub round length & cold starts:** With default `--round=10s`, overflow starts later under a tight 2 s SLO; shortening
  to `--round=5s` cut late messages sharply (down to 0.0% for warm RabbitMQ over real Headscale + mTLS). Cold RabbitMQ
  runs react more slowly than Redis because RabbitMQ's management statistics refresh asynchronously every ~5 s.
- **Graceful scale-down for slow jobs (verified on `k3s-pc`, 20 s jobs, `slo: 5m`, `START_LIMIT=4m`):** With one busy
  pod and one idle pod, Auto scaled `2→1` mid-job by protecting the busy pod (`pod-deletion-cost: "100"`) and removing
  only the idle pod; with both pods busy, scale-down was deferred until both jobs finished, resulting in 0 interrupted jobs.

### When it helps

- Good fit: the load goes up and down, one cluster is sometimes full, and another one has free space.
- No gain: every cluster always keeps up, or all clusters are full at the same time.
- Not for: web requests that a user waits for.

## How it works

1. **Measure.** The agent in each cluster watches the queue and the workers during normal work. When the workers are
   busy, it measures the intervals between completions to learn their sustained rate (which works for both fast CPU
   messages and slower GPU jobs). For workers requesting `nvidia.com/gpu`, it also learns throughput per GPU model. Each
   cluster and each application has its own capacity, because machines differ.
2. **Choose the number of workers.** This is what ARCHES does. Every five seconds it looks at how much arrives, how much
   waits and what the workers can do, and picks a number of workers. It uses two models that are already trained and come
   with the agent. The measured capacity is the safety net, so that it does not pick too few. If the agent already knows
   from its measurements which workers on which nodes are enough, it takes exactly those.
3. **Share.** Every five seconds (configurable with `--round`) the agents report to the hub, one small program in one
   of the clusters. If a cluster cannot do its work even with more workers, the hub decides how much leaves and where it
   goes.
4. **Move.** The agents send the messages directly to each other, encrypted. The hub never sees them. A message leaves
   its first queue only after the other cluster has saved it.

If the hub is off, every cluster goes on alone.

## How does it decide where workers run?

Three questions, one after the other.

**1. Can the cluster do it alone?** Every cluster does its own work first. As long as it keeps up, also by adding workers,
nothing leaves. Only what is too much goes to other clusters.

**2. Which cluster helps?** The hub leaves out every cluster that

- is not connected,
- has no free CPU, memory or GPU for another worker, or
- is too far away or too slow, so that a message would take longer than its time limit (`slo`).

From the others it takes the one that needs the fewest additional resources for this work. If one is not enough, the next
one gets the rest. If several applications need help, the one with the shortest time limit chooses first.

Example: `cluster-1` has 500 messages per second too much, and each may take 200 ms.

| | One worker does | Workers needed | Part of the cluster | Time per message | |
|---|---|---|---|---|---|
| `cluster-2` | 150/s | 4 | 10% | 53 ms | **chosen** |
| `cluster-3` | 300/s | 2 | 25% | 47 ms | costs more |
| `cluster-4` | 600/s | 1 | 5% | 198 ms | too far away |

The tenth that stays free as a reserve is included. If the application never ran in a cluster, its speed there is not
known. The hub then assumes the slowest worker that it knows, and corrects this as soon as the workers there are measured.

**3. How many workers, and on which node?** The hub does not decide this. The agent in that cluster does:

- *How many:* it starts with one worker. When that one is ready, the first messages come, and ARCHES adds more as needed.
- *Which node:* for each node the agent estimates how many messages per second one more worker there would add, and takes
  the best one. For this, put `schedulerName: constellation` into the pod template of your Deployment. Without it,
  Kubernetes chooses the node.

## Is it a load balancer?

Not quite. It does share work, but a load balancer spreads requests over servers that are already running.

| | Load balancer | Constellation |
|---|---|---|
| What it shares | Requests, for example HTTP | Messages in a queue |
| When | For every request | Only when a cluster cannot keep up |
| By what | Usually turns, weights or the number of open requests | Measured capacity, time limit and distance |
| Number of workers | Does not change it | Sets it |
| Application not running there | Cannot send there | Installs it first, if you allow it |

With the numbers from the first example: a load balancer that sends half of the 1500 messages to each side gives 750 to
`cluster-2`. It can only do 700, so messages pile up there while `cluster-1` has free capacity. Constellation sends only
what `cluster-1` cannot do. If the load falls to 800, it sends nothing.

So it is closer to a load balancer and an autoscaler in one, made for queues.

For RabbitMQ, see [setup](deploy/README.md#rabbitmq), [multi-cluster transfer](deploy/README.md#rabbitmq-transfer) and [broker CPU profiling](deploy/README.md#rabbitmq-cpu-profiling).
The multi-cluster instructions below use Redis Streams.

## What you need

- Two or more Kubernetes clusters, and `kubectl` access to each of them.
- An application that reads a Redis Stream (or RabbitMQ queue) and acknowledges each message.
- Either a **Managed Constellation control plane token** (`CONSTELLATION_TOKEN` via `constellation signup`, no Headscale
  setup needed) **or** your own [Headscale](https://headscale.net) server reachable by HTTPS. The clusters do not have to
  reach each other directly.
- Optional (only if building custom images from source): Go 1.27, Docker, and an image registry.

## 1. Install (or build from source)

Download the prebuilt CLI archive for macOS or Linux (`amd64` / `arm64`) from
[GitHub Releases](https://github.com/kemalcanbora/constellation/releases). Prebuilt multi-arch container images are
published at `ghcr.io/kemalcanbora/constellation:latest` and used automatically when `--image` is omitted.

To build from source instead:

```sh
go build -o bin/constellation ./cmd/constellation
export PATH="$PWD/bin:$PATH"
```

Custom container image (set `ARCH` to `amd64` or `arm64`):

```sh
export IMAGE=registry.example.com/constellation-agent:v1 ARCH=amd64
build=$(mktemp -d)
CGO_ENABLED=0 GOOS=linux GOARCH=$ARCH go build -ldflags="-s -w" -o "$build/constellation" ./cmd/constellation
cp -R bundles "$build/"
docker build --platform linux/$ARCH -f deploy/Dockerfile -t "$IMAGE" "$build"
docker push "$IMAGE"
```

If your clusters have both kinds of nodes, build one image for each and join them under one name with
`docker manifest create`.

## 2. Install the hub

Choose either **Managed** (zero Headscale setup on your side; each customer is isolated to its own Headscale tenant and
ACL) or **Self-Hosted** (your own Headscale server).

### Option A: Managed control plane (recommended for customers)

1. Register an isolated tenant from the CLI with your beta invite code (verifies your email with a 6-digit code and
   prints your one-time `CONSTELLATION_TOKEN`):

```sh
constellation signup --managed https://mesh.hyades.sh
```

   *(Alternatively, an operator can issue a token directly via `constellation control tenant create`.)* This token can only
   mint short-lived single-use keys and clean up nodes inside your own isolated tenant — it never exposes the Headscale
   admin API or other tenants.
2. Export it and install the hub in `cluster-1`:

```sh
export CONSTELLATION_TOKEN="cst_..."
constellation --context cluster-1 init --managed https://mesh.hyades.sh
```

The CLI fetches your tenant's Headscale URL, verifies your isolated ACL (`tcp:7443` and `tcp:7444` only within your
tenant), and mints a single-use 30-minute pre-auth key automatically.

### Option B: Self-hosted Headscale

- **Automatic (recommended, Headscale `policy.mode: database`):** Create a Headscale API key once
  (`headscale apikeys create --expiration 365d`) and let Constellation create the tenant user, apply per-tenant ACL
  isolation (`tcp:7443`, `tcp:7444`), and mint single-use 30-minute pre-auth keys automatically:

```sh
export HEADSCALE_API_KEY="hskey-api-..."
constellation --context cluster-1 init --headscale https://headscale.example.com --tenant acme --image "$IMAGE"
```

*(If your Headscale server manages ACLs from a static file instead of `database` mode, pass `--no-acl`.)*

- **Manual pre-auth key:** If you prefer not to give the CLI a Headscale API key, create a non-ephemeral key on your
  Headscale server (`headscale preauthkeys create --user <id> --reusable --expiration 3h`) and pass `HEADSCALE_KEY`:

```sh
export HEADSCALE_KEY="hskey-auth-..."
constellation --context cluster-1 init --headscale https://headscale.example.com --image "$IMAGE"
```

`--context` is the name of the cluster in your kubeconfig, as with kubectl.

## 3. Connect the clusters

Each cluster needs a token file of its own, including the hub's cluster. With `--managed` (`CONSTELLATION_TOKEN`) or
self-hosted `HEADSCALE_API_KEY`, `constellation token` automatically mints a fresh single-use 30-minute pre-auth key for
each cluster — no manual Headscale commands needed. In this example work arrives in `cluster-1`, and `cluster-2` helps:

```sh
constellation --context cluster-1 token --name cluster-1 --out cluster-1.token
constellation --context cluster-1 token --name cluster-2 --out cluster-2.token
constellation --context cluster-1 join --token-file cluster-1.token --image "$IMAGE" --namespace my-app
constellation --context cluster-2 join --token-file cluster-2.token --image "$IMAGE" --install-apps
rm cluster-1.token cluster-2.token
```

Any number of clusters can join in the same way.

- `--namespace` is the namespace of your application. The agent only looks after applications in its own namespace. For a
  cluster that only helps, leave it out.
- `--install-apps` lets this cluster start applications of the other clusters. Without it, it only sends work away or
  takes work for applications that you installed there yourself.
- `--storage-class` / `--storage-size` (default `1Gi`): `constellation-redis` automatically uses a PersistentVolumeClaim
  when the cluster has a default StorageClass (so queued work survives pod restarts), and falls back to `emptyDir` otherwise.
- `--gpu-runtime-class` (e.g. `nvidia`): sets `runtimeClassName` on `constellation-profiler` so `nvidia-smi` live GPU
  utilization works on desktop/datacenter NVIDIA nodes where the NVIDIA runtime is not the cluster default.
- `--image` defaults to the official multi-arch release image (`ghcr.io/kemalcanbora/constellation:latest`); pass `--image`
  only if you built a custom image.
- The token file is secret. Whoever has it can join under that name; delete it right after `join`.
- Want to test without touching a production app? See [examples/quickstart](examples/quickstart/README.md) for a 3-minute demo.

## 4. Add your application

Create a `Consumer` next to your Deployment, in the cluster where the work arrives:

```yaml
apiVersion: constellation.io/v1alpha1
kind: Consumer
metadata:
  name: orders
spec:
  mode: Auto
  deployment: order-consumer
  batchSize: 5
  minReplicas: 1
  maxReplicas: 8
  slo: 2s
  queue:
    type: redis
    address: redis:6379
    dedicatedDeployment: redis
    stream: orders
    group: workers
  remote:
    env:
      host: REDIS_HOST
      port: REDIS_PORT
      stream: STREAM
```

```sh
kubectl --context cluster-1 -n my-app apply -f consumer.yaml
```

| Field | Meaning |
|---|---|
| `mode` | `Auto`: the agent sets the number of workers. `Observe` (default): it only recommends one |
| `deployment` | The Deployment of your workers. Leave `replicas` out of it, and use no HPA or KEDA on it |
| `batchSize` | How many messages a worker reads at once: 1, 5, 10 or 20 |
| `slo` | How long a message may take, from the queue to done |
| `queue.dedicatedDeployment` | The Redis Deployment, if only this application uses it. Otherwise leave it out |
| `queue.secretRef` | Optional Secret in the same namespace with `password` (and optional `username`, `ca.crt`) for Redis auth / TLS |
| `queue.tls` | Set `true` to connect to Redis over TLS (uses `ca.crt` from `queue.secretRef` if present, else system CAs) |
| `remote.env` | The variables that tell your workers where the queue is. Another cluster starts them with its own values. Without `remote`, no other cluster installs the application |

## 5. Look at it

```sh
constellation --context cluster-1 clusters
constellation --context cluster-1 apps
constellation --context cluster-1 ui
kubectl --context cluster-1 -n my-app get consumers.constellation.io
```

`clusters` shows the connected clusters, their free space and how far apart they are. `apps` shows the table from above:

| Column | Meaning |
|---|---|
| `DOES` | Messages per second that are done there now |
| `CAN DO` | The measured capacity of these workers. `-`: not measured yet |
| `WAITING` | Messages in the queue there |
| `SENT THERE` | Messages per second that the hub sends there |

`ui` port-forwards the hub's embedded read-only Web UI to `http://127.0.0.1:7445` (configurable with `--listen`,
`--no-open`, or `--demo` to preview the layout without a cluster). It displays:

- **Live Cluster Topology:** drag-and-drop cluster cards, cross-cluster flow rates, and measured RTT.
- **Applications & Queue Flows:** throughput sparklines, placement tables, and the concrete reason overflow is active
  (`fits`, `mayAdd`, measured capacity vs incoming rate).
- **Nodes & GPUs:** Kubernetes resource allocations (`req` / `alloc`) shown separately from live kernel hardware load
  (`/proc/stat` CPU%, `/proc/meminfo` RAM%, Jetson `/sys/devices/**/gpu.0/load`, and `nvidia-smi` for desktop/datacenter
  NVIDIA GPUs).

The last command shows one cluster: the number of workers, the number that the agent suggests and the capacity.

## Forecast (optional)

With a forecast, another cluster has a worker ready before the load comes. Build the image and give it to `init`:

```sh
docker build -t registry.example.com/constellation-forecaster:v1 forecaster
docker push registry.example.com/constellation-forecaster:v1
constellation --context cluster-1 init --headscale https://headscale.example.com --image "$IMAGE" \
  --forecaster registry.example.com/constellation-forecaster:v1
```

It needs about 2.5 GB of memory and no GPU.

## Remove it

The hub's cluster comes last:

```sh
constellation --context cluster-2 leave
constellation --context cluster-1 leave --namespace my-app
constellation --context cluster-1 leave --hub
```

`leave` first drains and finishes the work of other clusters. Your applications and `Consumer` resources stay.

- **Automatic Headscale cleanup:** If `CONSTELLATION_TOKEN` (Managed mode) or `HEADSCALE_API_KEY` (Self-Hosted API mode)
  is exported in your shell, `leave` automatically deletes the leaving cluster's node(s) from Headscale.
- **Manual mode (`HEADSCALE_KEY` only):** Delete the old node records and pre-auth keys on your Headscale server manually.

## Operating a Managed multi-tenant control plane

To host a shared Headscale server for multiple customers with strict network-level isolation:

1. Enable database policy mode in Headscale's `config.yaml`:

```yaml
policy:
  mode: database
```

2. Run `constellation control serve` on the same private Docker network as Headscale (keep `HEADSCALE_API_KEY` and
   `CONTROL_ADMIN_TOKEN` strictly on the server, and block `/v1/admin/` at your reverse proxy):

```sh
constellation control serve \
  --listen=:8090 \
  --headscale-internal=http://headscale:8080 \
  --headscale-public=https://mesh.hyades.sh \
  --control-public=https://mesh.hyades.sh \
  --state=/var/lib/constellation-control/tenants.json
```

Customer tokens are persisted only as SHA-256 hashes (verified in constant time), and each tenant receives an isolated
Headscale grant allowing only `tcp:7443` and `tcp:7444` between its own nodes.

- **Invite-only CLI signup with email OTP (optional):** Set `CONTROL_INVITE_CODE` (comma-separated codes) and
  `RESEND_API_KEY` (or `RESEND_API`) to let beta customers run `constellation signup --managed <url>` (emails a
  single-use 6-digit verification code valid for 10 minutes, provisions the tenant on verification, prints the one-time
  `CONSTELLATION_TOKEN` in the terminal, rate-limits per IP, and rejects duplicate tenant names with `409 Conflict`).
- **Welcome & owner notification emails:** Configure `--email-from` and optional `CONTROL_NOTIFY_EMAIL` to send Resend
  welcome emails (with setup commands, never emailing the secret token) and notify the operator on new signups.

3. Provision, list, or revoke customer tenants from the server (or from your signup/billing backend over the internal
   network):

```sh
# Create an isolated tenant and print its one-time CONSTELLATION_TOKEN (cst_...)
docker exec constellation-control /constellation control tenant create --name acme

# List active tenant tokens (prefixes only, never plaintext secrets)
docker exec constellation-control /constellation control tenant list

# Revoke all tokens, delete all Headscale nodes of that tenant, and remove its ACL grant
docker exec constellation-control /constellation control tenant delete --name acme
```

## Limits

- Cross-cluster transfers support Redis Streams and RabbitMQ. RabbitMQ requires pre-provisioned helper queues and workers. Automatic application installation is Redis-only.
- A message can be processed twice after a crash, so processing must be idempotent. The order is not kept.
- Applications that use persistent/host volumes (other than `emptyDir`, `Secret`, and `ConfigMap`) or a custom service account are not installed in other clusters. Referenced Secrets and ConfigMaps are copied over mTLS with app-prefixed names and removed on `leave`.
- Images must exist for the architecture of the other cluster.
- Tested so far with up to three clusters (`k3s-pc`, `agx15`, and a third `kind` cluster) and two concurrent applications.

More detail is in [deploy/README.md](deploy/README.md).
