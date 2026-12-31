# Constellation

**Queue-aware multi-cluster autoscaling and overflow routing for Kubernetes.**

Your workers pull jobs from a Redis Stream or RabbitMQ queue. When traffic spikes beyond what one Kubernetes cluster can
handle — whether CPU, memory, or GPUs — Constellation scales locally first, then forwards only the excess jobs to other
clusters that have free capacity. No changes to your producers or workers.

![Live GPU overflow in Constellation UI](docs/live-cuda-overflow.gif)
*Real live capture (`constellation ui`): a local GPU cluster (`k3s-pc`, RTX 4070) hitting GPU capacity on a PyTorch CUDA
workload and overflowing excess jobs over encrypted Headscale + mTLS to idle Jetson GPUs (`agx15`), with real kernel
GPU utilization.*

---

## What you get

Install Constellation once and attach a `Consumer` resource to your existing worker Deployment:

- **Scale locally first.** Constellation learns each cluster's real worker throughput directly from live job completions
  (including heterogeneous GPU models) — no manual benchmarks or synthetic load tests. When load drops, busy pods are
  protected so running jobs finish uninterrupted.
- **Spill only the excess.** While a cluster can keep up on its own, nothing leaves. Once it runs out of room or hits
  its replica limit, only the overflow is forwarded to idle clusters over mTLS. When the spike ends, remote helpers stop
  automatically.
- **Zero application code changes.** Keep your existing producers, consumers, and queues. For Redis Streams,
  Constellation can also install the helper Deployment (including referenced Secrets and ConfigMaps) on the remote
  cluster automatically.
- **Live observability (`constellation ui` & `constellation apps`).** See every cluster, live overflow routes, why
  overflow is active, and real per-node CPU, RAM, and GPU load.

### When it helps

- **Great fit:** Bursty asynchronous queue workloads (AI/GPU inference, video/image/audio processing, OCR, background
  jobs) where one cluster fills up while another cluster (on-prem, edge, or cloud) has idle capacity.
- **No gain:** Every cluster always keeps up on its own, or all clusters are saturated at the same time.
- **Not for:** Synchronous HTTP/web requests where a user is waiting on a direct response.

---

## How it works

1. **Measure:** The agent in each cluster observes queue arrivals, backlog, and real completion intervals to learn what
   each worker (and GPU model) can sustain.
2. **Scale locally:** Every five seconds, the agent adjusts worker replicas to meet your `slo`, keeping a small reserve
   and avoiding interrupting in-flight jobs during scale-down.
3. **Decide globally:** Every five seconds, agents report capacity, free space, and peer latency to the hub. If a
   cluster cannot keep up even after scaling locally, the hub chooses the cheapest connected cluster that can meet the
   `slo` and routes only the excess.
4. **Move safely:** Agents forward messages directly to each other over mTLS (the hub never sees message payloads). A
   message is acknowledged on the source queue only after the target cluster has saved it.

If the hub is unreachable, every cluster continues scaling locally on its own.

### How is it different from a load balancer?

| | Load balancer | Constellation |
|---|---|---|
| **What it shares** | Synchronous requests (e.g. HTTP) | Asynchronous queue messages |
| **When it routes remotely** | Every request | Only when the home cluster cannot keep up |
| **How it decides** | Round-robin, weights, or open connections | Learned worker capacity, queue SLO, and latency |
| **Autoscaling** | Does not change worker counts | Scales local and remote workers automatically |
| **Remote app missing** | Cannot route there | Can install it automatically (Redis Streams) |

---

## Quickstart

Want to see overflow in action without touching a production app? Follow the
[3-minute quickstart demo](examples/quickstart/README.md).

### What you need

- Two or more Kubernetes clusters with `kubectl` access.
- A worker Deployment reading from a Redis Stream (or RabbitMQ queue — see [deploy/README.md](deploy/README.md#rabbitmq)).
- Either a **Managed control plane token** (`CONSTELLATION_TOKEN` via `constellation signup`, zero Headscale setup)
  **or** your own [Headscale](https://headscale.net) server reachable over HTTPS.

### 1. Install the CLI

Download the prebuilt binary for macOS or Linux (`amd64` / `arm64`) from
[GitHub Releases](https://github.com/hyades-sh/constellation/releases).

Constellation automatically uses the official multi-arch container image `ghcr.io/hyades-sh/constellation:latest`
when `--image` is omitted.

<details>
<summary>Build CLI or custom container image from source (optional, requires Go 1.27 &amp; Docker)</summary>

```sh
go build -o bin/constellation ./cmd/constellation
export PATH="$PWD/bin:$PATH"
```

```sh
export IMAGE=registry.example.com/constellation:v1 ARCH=amd64
build=$(mktemp -d)
CGO_ENABLED=0 GOOS=linux GOARCH=$ARCH go build -ldflags="-s -w" -o "$build/constellation" ./cmd/constellation
cp -R bundles "$build/"
docker build --platform linux/$ARCH -f deploy/Dockerfile -t "$IMAGE" "$build"
docker push "$IMAGE"
```

</details>

### 2. Install the hub

#### Option A: Managed control plane (recommended, no Headscale setup)

1. Sign up from the CLI with your beta invite code (verifies your email with a 6-digit code and prints your one-time
   `CONSTELLATION_TOKEN` scoped exclusively to your isolated tenant):

```sh
constellation signup --managed https://mesh.hyades.sh
```

2. Export the token and install the hub on `cluster-1`:

```sh
export CONSTELLATION_TOKEN="cst_..."
constellation --context cluster-1 init --managed https://mesh.hyades.sh
```

#### Option B: Self-hosted Headscale

- **Automatic (recommended, Headscale `policy.mode: database`):** Create a Headscale API key once
  (`headscale apikeys create --expiration 365d`). Constellation creates the tenant user, isolates its ACL to
  `tcp:7443` and `tcp:7444`, and mints short-lived single-use pre-auth keys automatically:

```sh
export HEADSCALE_API_KEY="hskey-api-..."
constellation --context cluster-1 init --headscale https://headscale.example.com --tenant acme
```

*(Pass `--no-acl` if your Headscale manages ACLs from a static file.)*

- **Manual pre-auth key:** Create a non-ephemeral key on your Headscale server and export `HEADSCALE_KEY`:

```sh
export HEADSCALE_KEY="hskey-auth-..."
constellation --context cluster-1 init --headscale https://headscale.example.com
```

### 3. Connect your clusters

Issue a join token for each cluster (including the hub's cluster). In Managed and Headscale API modes, `token` mints a
fresh single-use pre-auth key automatically:

```sh
constellation --context cluster-1 token --name cluster-1 --out cluster-1.token
constellation --context cluster-1 token --name cluster-2 --out cluster-2.token

constellation --context cluster-1 join --token-file cluster-1.token --namespace my-app
constellation --context cluster-2 join --token-file cluster-2.token --install-apps
rm cluster-1.token cluster-2.token
```

Useful `join` flags:

- `--namespace`: Namespace containing your application's `Consumer` resources (omit on helper-only clusters).
- `--install-apps`: Allow this cluster to start helper copies of other clusters' applications (Redis Streams).
- `--gpu-runtime-class nvidia`: Set `runtimeClassName` on the node profiler so `nvidia-smi` reports live GPU
  utilization on desktop/server NVIDIA nodes where the NVIDIA runtime is not the default.
- `--storage-class` / `--storage-size`: Configure persistent storage for `constellation-redis` (auto-detects the
  cluster's default StorageClass when present).

### 4. Attach your application

Create a `Consumer` next to your worker Deployment in the home cluster:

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
| `mode` | `Auto` scales workers automatically; `Observe` (default) only reports recommendations without changing replicas |
| `deployment` | Target worker Deployment (omit `replicas`, and do not attach HPA or KEDA to it) |
| `batchSize` | Messages a worker reads per batch (`1`, `5`, `10`, or `20`) |
| `slo` | Target end-to-end time from queue entry to completion |
| `queue.dedicatedDeployment` | Set if Redis is dedicated to this application; otherwise omit |
| `queue.secretRef` / `queue.tls` | Optional Secret (`password`, optional `username`, `ca.crt`) and TLS toggle for Redis |
| `remote.env` | Environment variables your worker reads for queue connection; required for automatic remote install |

### 5. Watch it live

```sh
constellation --context cluster-1 clusters
constellation --context cluster-1 apps
constellation --context cluster-1 ui
```

`constellation ui` port-forwards the hub's embedded read-only dashboard to `http://127.0.0.1:7445` (supports `--listen`,
`--no-open`, and `--demo` to preview without a cluster). It shows:

- **Live Cluster Topology:** Drag-and-drop cluster cards, live overflow routes, and peer RTT.
- **Applications & Queue Flows:** Throughput sparklines, placement tables, and the concrete reason overflow is active.
- **Nodes & GPUs:** Kubernetes allocations (`req` / `alloc`) separated cleanly from live Linux kernel hardware load
  (`/proc/stat` CPU%, `/proc/meminfo` RAM%, Jetson sysfs GPU%, and `nvidia-smi`).

![Interactive drag-and-drop topology and UI overview using constellation ui --demo](docs/ui-tour.gif)
*Interactive UI preview (`constellation ui --demo`): drag-and-drop topology, dynamic Bezier flow arrows, overflow
explanations, sparklines, and per-node GPU allocation vs live load.*

---

## Optional: Proactive forecasting

With the optional TimesFM forecaster, Constellation pre-warms a remote worker before a predicted spike arrives:

```sh
docker build -t registry.example.com/constellation-forecaster:v1 forecaster
docker push registry.example.com/constellation-forecaster:v1
constellation --context cluster-1 init --managed https://mesh.hyades.sh \
  --forecaster registry.example.com/constellation-forecaster:v1
```

---

## Remove it

Disconnect member clusters first, then the hub:

```sh
constellation --context cluster-2 leave
constellation --context cluster-1 leave --namespace my-app
constellation --context cluster-1 leave --hub
```

`leave` finishes in-flight remote work first while leaving your applications and `Consumer` resources untouched. When
`CONSTELLATION_TOKEN` (Managed) or `HEADSCALE_API_KEY` (Self-Hosted) is exported, `leave` also deletes the cluster's
Headscale node records automatically.

---

## Operating a Managed multi-tenant control plane

To host a shared Headscale server with strict per-tenant isolation:

1. Enable database policy mode in Headscale's `config.yaml`:

```yaml
policy:
  mode: database
```

2. Run `constellation control serve` next to Headscale on a private Docker network (keep `HEADSCALE_API_KEY` and
   `CONTROL_ADMIN_TOKEN` strictly on the server, and block `/v1/admin/*` at your reverse proxy):

```sh
constellation control serve \
  --listen=:8090 \
  --headscale-internal=http://headscale:8080 \
  --headscale-public=https://mesh.hyades.sh \
  --control-public=https://mesh.hyades.sh \
  --state=/var/lib/constellation-control/tenants.json
```

- Customer tokens are stored only as SHA-256 hashes (verified in constant time), and each tenant gets an isolated
  Headscale grant limited to `tcp:7443` and `tcp:7444` within its own nodes.
- Set `CONTROL_INVITE_CODE` (comma-separated codes) and `RESEND_API_KEY` (or `RESEND_API`) to enable invite-only CLI
  signup (`constellation signup`) with 6-digit email OTP verification, IP rate limiting, and optional
  `CONTROL_NOTIFY_EMAIL` alerts.

3. Manage tenants directly on the server:

```sh
docker exec constellation-control /constellation control tenant create --name acme
docker exec constellation-control /constellation control tenant list
docker exec constellation-control /constellation control tenant delete --name acme
```

---

## Current limits

- **Brokers:** Supports Redis Streams and RabbitMQ (no Kafka yet). Automatic remote app installation (`--install-apps`)
  is Redis Streams only; RabbitMQ requires pre-provisioned helper queues and workers.
- **Delivery semantics:** At-least-once (a crash can cause duplicate processing, so workers should be idempotent); strict
  global ordering is not preserved.
- **Remote install constraints:** Workers using persistent/host volumes (other than `emptyDir`, `Secret`, and
  `ConfigMap`) or custom ServiceAccounts are not installed remotely. Worker images must support the target cluster's
  architecture.

More technical details are in [deploy/README.md](deploy/README.md).

## License

Licensed under the [Apache License 2.0](LICENSE).
