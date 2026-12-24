# Constellation

Constellation shares the work of queue consumers between Kubernetes clusters. When one cluster cannot keep up, part of
its messages is processed in another cluster that has free capacity. Your producers and consumers stay unchanged.

## How it works

- An **agent** runs in every cluster. It measures the queue and the workers, and chooses the number of workers (ARCHES).
- One **hub** runs in one of the clusters. Every 10 seconds it decides how much work goes where. Work stays at home as
  long as the home cluster can do it in time.
- The agents send the messages directly to each other, encrypted. The hub never sees them.
- If the hub is off, every cluster goes on alone.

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

`clusters` shows the connected clusters, their free space and the round trips. `apps` shows where the work of each
application is done.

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
