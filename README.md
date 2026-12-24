# Constellation

Your workers take messages from a queue. Sometimes more messages arrive than one Kubernetes cluster can handle, while
another cluster has nothing to do. Constellation sends the part that is too much to the other cluster. The goal: every
message is done in time, with as few workers as possible.

## What you get

You install it once and tell it which application to look after. From then on:

- **The right number of workers.** Not too few, so messages do not wait. Not too many, so nothing is wasted. You do not
  set the number any more.
- **Help from other clusters.** When yours is full, the rest of the work is done elsewhere. When the load falls, the work
  stays at home again and the helpers stop after ten minutes without work.
- **A view of it all.** `constellation apps` shows who does what:

```
my-app/orders: 1500 messages/s arrive in edge-1
  CLUSTER  WORKERS  DOES    CAN DO  WAITING  SENT THERE
  edge-1   2        1000/s  1000/s  40       -
  lab      4        500/s   900/s   5        500/s
```

In this example 1500 messages arrive every second. `edge-1` can do 1000 of them, so `lab` does the other 500.

You do not change your producers or your workers, and there is no training and no test load.

### Does it work?

One run each on two real clusters: a PC at home that got 5% more than it can do, and four Jetsons in a lab that helped.
About 2 million messages in three minutes. "Late" means later than 2 seconds.

| | Late without help | Late with help | Lost |
|---|---|---|---|
| Application already running in the lab, SSH tunnel | 89% | 1% | 0 |
| Application had to be installed first, over Headscale | 83% | 19% | 0 |

Starting the application in the other cluster takes time, and messages are late until it runs. The optional forecast
starts it earlier. Help also costs workers: in the second run 1344 worker-seconds instead of 388.

### When it helps

- Good fit: the load goes up and down, one cluster is sometimes full, and another one has free space.
- No gain: your cluster always keeps up, or all clusters are full at the same time.
- Not for: web requests that a user waits for.

## How it works

1. **Measure.** The agent in each cluster watches the queue and the workers during normal work. When the workers are
   busy, it counts how many messages they finish per second. So it learns, for example, that two workers here do 1000 messages
   per second. That is the capacity. Each cluster and each application has its own, because machines differ.
2. **Choose the number of workers.** This is what ARCHES does. Every five seconds it looks at how much arrives, how much
   waits and what the workers can do, and picks a number of workers. It uses two models that are already trained and come
   with the agent. The measured capacity is the safety net, so that it does not pick too few. If the agent already knows
   from its measurements which workers on which nodes are enough, it takes exactly those.
3. **Share.** Every ten seconds the agents report to the hub, one small program in one of the clusters. If a cluster cannot
   do its work even with more workers, the hub decides how much leaves and where it goes.
4. **Move.** The agents send the messages directly to each other, encrypted. The hub never sees them. A message leaves
   the home queue only after the other cluster has saved it.

If the hub is off, every cluster goes on alone.

## What you need

- Two or more Kubernetes clusters, and `kubectl` access to each of them.
- An application that reads a Redis Stream through a consumer group and acknowledges each message.
- A [Headscale](https://headscale.net) server that all clusters reach by HTTPS, best on port 443. The clusters do not have
  to reach each other.
- An image registry that the clusters can pull from.
- Go 1.27 and Docker, to build.

## 1. Build

The command line tool:

```sh
go build -o bin/constellation ./cmd/constellation
export PATH="$PWD/bin:$PATH"
```

The image. Set `ARCH` to `amd64` or `arm64`, as your nodes are:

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

Create a key on the Headscale server. Do not make it `--ephemeral`: Headscale would delete a cluster that is off for a
few minutes.

```sh
headscale preauthkeys create --user <id> --reusable --expiration 3h
```

Then, for the cluster that will run the hub:

```sh
export HEADSCALE_KEY=<key>
constellation --context hub-cluster init --headscale https://headscale.example.com --image "$IMAGE"
```

`--context` is the name of the cluster in your kubeconfig, as with kubectl.

## 3. Connect the clusters

For each cluster, write a token file and join with it. The hub's cluster can join too, with a token of its own.

```sh
constellation --context hub-cluster token --name edge-1 --out edge-1.token
constellation --context edge-1 join --token-file edge-1.token --image "$IMAGE" --namespace my-app --install-apps
rm edge-1.token
```

- `--namespace` is the namespace of your application. The agent only looks after applications in its own namespace.
- `--install-apps` lets this cluster start applications of the other clusters. Without it, it only sends work away or
  takes work for applications that you installed there yourself.
- The token file is secret. Whoever has it can join under that name.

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
kubectl --context edge-1 -n my-app apply -f consumer.yaml
```

| Field | Meaning |
|---|---|
| `mode` | `Auto`: the agent sets the number of workers. `Observe` (default): it only recommends one |
| `deployment` | The Deployment of your workers. Leave `replicas` out of it, and use no HPA or KEDA on it |
| `batchSize` | How many messages a worker reads at once: 1, 5, 10 or 20 |
| `slo` | How long a message may take, from the queue to done |
| `queue.dedicatedDeployment` | The Redis Deployment, if only this application uses it. Otherwise leave it out |
| `remote.env` | The variables that tell your workers where the queue is. Another cluster starts them with its own values. Without `remote`, no other cluster installs the application |

## 5. Look at it

```sh
constellation --context hub-cluster clusters
constellation --context hub-cluster apps
kubectl --context edge-1 -n my-app get consumers.constellation.io
```

`clusters` shows the connected clusters, their free space and how far apart they are. `apps` shows the table from above:

| Column | Meaning |
|---|---|
| `DOES` | Messages per second that are done there now |
| `CAN DO` | The measured capacity of these workers. `-`: not measured yet |
| `WAITING` | Messages in the queue there |
| `SENT THERE` | Messages per second that the hub sends there |

The last command shows one cluster: the number of workers, the number that the agent suggests and the capacity.

## Forecast (optional)

With a forecast, the other cluster has a worker ready before the load comes. Build the image and give it to `init`:

```sh
docker build -t registry.example.com/constellation-forecaster:v1 forecaster
docker push registry.example.com/constellation-forecaster:v1
constellation --context hub-cluster init --headscale https://headscale.example.com --image "$IMAGE" \
  --forecaster registry.example.com/constellation-forecaster:v1
```

It needs about 2.5 GB of memory and no GPU.

## Remove it

The hub's cluster comes last:

```sh
constellation --context edge-1 leave --namespace my-app
constellation --context hub-cluster leave --hub
```

`leave` first finishes the work of other clusters. Your applications stay. Run it once for each namespace that you used. Afterwards delete the nodes and the key on the
Headscale server.

## Limits

- Only Redis Streams, and only a Redis without a password.
- A message can be processed twice after a crash, so processing must be idempotent. The order is not kept.
- Applications that use Secrets, ConfigMaps, volumes (except `emptyDir`) or a service account are not installed in other clusters.
- Images must exist for the architecture of the other cluster.
- Tested so far with two real clusters and one application.

More detail is in [deploy/README.md](deploy/README.md).
