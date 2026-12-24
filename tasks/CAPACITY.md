# How Constellation measures capacity

Read this alongside [ARCHES](ARCHES.md) and the [backlog](BACKLOG.md). The current implementation is a passive Kubernetes observer. The old offline calibration sweep has been removed.

## Customer workflow

The operator installs the Consumer CRD, an Observe Deployment and a profiler DaemonSet using [the deployment guide](../deploy/README.md). The application owner adapts [one YAML](../deploy/consumer-example.yaml) to the existing Deployment, actual batch size, Redis address, stream and group. The application can already have several pods. The observer never reduces it to one pod.

Use the default Stream mode with explicit acknowledgments, trustworthy lag and a group consuming from the beginning. Avoid NOACK, group resets and trimming unfinished entries. Use `dedicatedDeployment` only for a single Redis pod dedicated to the workload. Shared Redis can provide group counters, but unrelated CPU work breaks isolated service attribution. The current agent expects plaintext Redis without credentials. Redis Cluster, failover discovery and RabbitMQ have not been validated by these tests.

After installation, inspect the Consumer with the correct namespace and resource name.

```sh
kubectl -n "$NS" get consumers.constellation.io "$NAME" -o yaml
```

No extra customer database is needed. The agent writes Consumer status through the Kubernetes API. Kubernetes persists it in its own backing store. Check `lastUpdated`, `phase`, `profileState`, `profileSource` and `profileMessage` before using a number.

## Four values that answer different questions

| Status field | Meaning |
|---|---|
| `incomingMsgPerSec` | Messages arriving per second during the observed interval. |
| `completedMsgPerSec` | Messages acknowledged per second. At low load this can be far below capacity. |
| `capacityMsgPerSec` | Learned busy rate for the observed batch and count. The ARCHES table has no node dimension. |
| `forecastMsgPerSec` | Model estimate for the reported placement when compatible history exists. It predicts processing capability, not future arrivals. |

For a consumer group, cumulative completions are inferred from entries read minus pending messages. The change over elapsed seconds gives the completion rate. TestApp has a separate counter mode used in lab runs. The standard path does not inspect message contents. An empty queue gives little evidence of maximum throughput.

## Two learning paths

### Observed rate for ARCHES

[The observer](../internal/cli/observe.go) samples a stable deployment. Under sustained backlog, [online learning](../internal/arches/online.go) normally takes the median of three five-second completion rates for a batch and pod count. Ready and desired counts must agree. A drop of at least 20% from a known busy rate discards stale samples for that batch and adopts the lower rate immediately. This threshold is an existing controller heuristic.

Confirmed cells are persisted in `status.checkpoint`. Deployment revision or Consumer generation changes invalidate the checkpoint. Partial windows are transient. Above the policy range the agent can still observe throughput without issuing a replica recommendation.

### Placement-aware CPU model

1. [Node profilers](../internal/cli/agent_profile.go) read local pod CPU counters through a read-only cgroup mount. [Fleet aggregation](../internal/cli/fleet.go) checks membership and aligned ten-second busy windows across nodes. All required reports must agree. No synthetic jobs are sent.
2. With N acknowledged messages, estimate cycles per message as `sum(local CPU seconds × sampled host Hz) / N`. At frequency f in MHz the CPU time per message is `cycles / (1000 × f)` milliseconds. Equal cycles across processors is an approximation. Aggregate ACKs do not reveal each pod's true share.
3. For an isolated Redis process, estimate service s in milliseconds as `1000 × Redis main-thread CPU seconds / N`. Producer activity is included. Estimate extra delay per host from measured calls per completion times the difference between its PING time and the fastest participating host. [The fitter](../internal/capacity/fleet.go) searches for a common nonnegative delay that reproduces the observed aggregate rate. It cannot separate network, client and scheduling delays.
4. [Component history](../internal/capacity/components.go) separates local, remote and mixed layouts. Local means all workers share the Redis host, remote means none do, and mixed means some do. CPU cycles, Redis service and per-host path waits are weighted by completed messages. The latest valid fitted frequency is retained. An invalid path fit can still update CPU or service observations.
5. For a candidate, `Components.Compose` selects compatible history. The pooled CPU mean supports unseen layouts and older checkpoints. The last fitted layout can supply fallback paths. Check the selected layout and missing hosts. A missing estimate is not zero throughput. `status.profileHistory` is separate from the ARCHES checkpoint. Revision, generation, batch and Redis identity, node or budget changes can invalidate history.
6. [The queue model](../internal/capacity/model.go) estimates each worker's wait. A returning worker sees the average queue with one worker of its class removed. With Q jobs ahead, Redis residence is `s × (1 + Q)` ms. Add compute time and other delay once. Each node contributes `1000 × workers / cycle_ms` messages/s. Sum those contributions. For a CPU budget q in cores and demand D in ms/message, the budget ceiling is `1000 × q / D`. Preserve the limits used by the relevant forecast path.

The optional hardware curve uses a busy-fraction versus frequency probe and bisection. The passive fleet fit uses sampled clocks. The historical paper's reference Redis service and regression coefficients are experiment results. Do not copy them into the customer configuration.

A fitted rate on the current window is a reconstruction. Score predictions only if they were recorded before the target measurement. For extra capacity, subtract the current reference rate from the candidate rate. Do not equate this difference with an individual worker's throughput.

## What has been demonstrated

| Archived comparison | Result and boundary |
|---|---|
| First TestApp series | 4.33% live error. Splitting CPU history in replay yielded 1.59%. |
| New TestApp series | Four pods, ten switches after two training visits. Live MAPE 1.60%, pooled replay 4.94%, last same-layout rate 1.79%. |
| Whisper Small | Two GPU workers, ten switches, one synthetic clip. Separate driver MAPE 2.09%. Automatic GPU placement forecasts remain deferred. |
| Fresh one-to-eight sweep | Throughput MAPE 4.82%. Seven marginal gains had 6.88% MAPE and 38 messages/s mean absolute error. |

MAPE is the mean absolute percentage error relative to each actual rate. The paper maps A to agx12, B to agx13, C to agx2 and D to agx15. The switch series kept Redis on B. Moving Redis to A with dynamic clocks produced 16.94% error in an earlier eight-case study. Warm revisits cannot resolve that failure. See [the paper](../paper/constellation.pdf) and [verification script](../paper/verify.py).

The [next step](ARCHES.md) is to evaluate candidate placements before a decision. Today the reported placement estimate and the ARCHES recommendation are separate.
