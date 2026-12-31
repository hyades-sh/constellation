# 3-Minute Quickstart Demo

Try Constellation across two Kubernetes clusters (`cluster-1` and `cluster-2`) without modifying any production app.

This demo runs a **real CPU workload** (PBKDF2-HMAC-SHA256 hashing per queued message — no synthetic sleep) over Redis
Streams in namespace `constellation-demo`:

- `cluster-1` receives 25 jobs/s (`maxReplicas: 2`, `5s` SLO).
- When `cluster-1` reaches capacity, Constellation automatically installs a helper copy of `demo-worker` into
  `cluster-2` and routes only the excess jobs over the encrypted Headscale mesh.

## 1. Connect your two clusters

Sign up for an isolated beta tenant (or use an existing `CONSTELLATION_TOKEN`):

```sh
constellation signup --managed https://mesh.hyades.sh
export CONSTELLATION_TOKEN="cst_..."

constellation --context cluster-1 init --managed https://mesh.hyades.sh
constellation --context cluster-1 token --name cluster-1 --out cluster-1.token
constellation --context cluster-1 token --name cluster-2 --out cluster-2.token

constellation --context cluster-1 join --token-file cluster-1.token --namespace constellation-demo
constellation --context cluster-2 join --token-file cluster-2.token --install-apps
rm cluster-1.token cluster-2.token
```

*(Pass `--image <your-image>` if using a custom build instead of the default GHCR image.)*

## 2. Deploy the demo workload on `cluster-1`

```sh
kubectl --context cluster-1 apply -f examples/quickstart/demo.yaml
```

## 3. Watch live overflow in the Web UI

```sh
constellation --context cluster-1 ui
```

Open `http://127.0.0.1:7445` to watch live cluster topology, cross-cluster flow rate, RTT, why overflow triggered, and
per-node real CPU/RAM/GPU utilization.

## 4. Clean up

```sh
kubectl --context cluster-1 delete -f examples/quickstart/demo.yaml
constellation --context cluster-2 leave
constellation --context cluster-1 leave --namespace constellation-demo
constellation --context cluster-1 leave --hub
```
