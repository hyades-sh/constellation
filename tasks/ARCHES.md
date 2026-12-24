# ARCHES handoff for Claude

Start here. Read [project rules](../CLAUDE.md), [capacity measurement](CAPACITY.md) and [deferred work](BACKLOG.md). Speak Turkish with the owner and keep replies short. Keep the existing capacity estimator stable. The next deliverable is an explainable **recommendation** for when to add a worker, how many workers to run and where the next worker could go. No new calibration sweep is needed.

## What already works

- [Agent](../internal/cli/agent.go) samples a Consumer and calls `arches.NewOnline` with `PolicyFixed`. This selects between pretrained PPO and decision-tree experts by a fixed rule. It does not train a model in the cluster. The learned selector exists separately. See [Go parity notes](done_step3_arches.md) and [controller](../internal/arches/controller.go).
- The bundled policy covers 1–8 pods and batch sizes 1, 5, 10 and 20. The customer declares a fixed batch for Stream metrics. Preserve it. The owner plans to train for larger ranges separately. Outside the policy range profiling can continue without a replica recommendation.
- Each control interval is five seconds by default. The expert proposes a count. The [online floor](../internal/arches/online.go) computes required throughput as `(1 + Margin) * incomingMsgPerSec + backlog / DrainSeconds`. The current defaults are 10% and 60 seconds. These are policy settings, not measured application costs or a forecast of future arrivals.
- The floor consults measured capacity and can use compatible predictions for unmeasured scale-up candidates. Backlog growth or age pressure can raise the floor. The controller takes the larger of proposal and floor. The agent bounds the published count by the Consumer limits. Stream counters alone cannot provide the oldest unfinished job's age.
- The current CRD supports only Observe. Its agent reports recommendations without changing replicas, scheduling pods or rewriting batch settings.

## Missing connection

Trace `Decide(m)` and then `applyProfile(...)` in [agent.go](../internal/cli/agent.go). The agent publishes a placement forecast **after** deciding. It does not enumerate alternative nodes for that decision. The table behind `EstimatedCapacity` is keyed by batch and replica count. Two placements of four replicas can have very different rates.

`SetProfile` accepts an ordered `capacity.Profile` and computes rates for prefixes of that order. `Components.Compose` produces a `PlacementProfile` for a specific set of nodes. These types answer different questions. Do not copy one current-placement rate into every candidate or assume one ordered prefix represents every possible placement. Keep the Python parity path intact.

## First implementation slice

1. Trace one stable Consumer snapshot through [profile selection](../internal/cli/agent_profile.go), [fleet aggregation](../internal/cli/fleet.go) and [component composition](../internal/capacity/components.go). Identify the last compatible snapshot available **before** the next decision. Never fit a candidate on its own target measurement.
2. Start with one additional pod and the current batch. Enumerate nodes where that pod could fit using workload requests and node constraints. Inspect [cluster accounting](../internal/cli/cluster.go). Free resources across several hosts do not guarantee a fit on any one host. Mark unverified scheduling constraints explicitly.
3. For each eligible host, append it to the current node multiset, preserving duplicate hosts. Compose the matching layout, evaluate `Rate`, apply the same Redis cap as the current path, and record the forecast source. Compute gain in messages/s against the same current reference for every candidate. Prefer a compatible saturated measurement for that reference. A missing profile is unknown capacity.
4. Compare the best supported candidate with the existing recommendation in Observe mode. For the first slice keep the existing recommendation intact and expose the alternative separately. Report current rate, required rate, candidate nodes, estimated gain, remaining deficit and why a candidate was skipped. Any new status fields need matching [CRD schema](../deploy/consumer-crd.yaml) and [deployment documentation](../deploy/README.md).
5. After validating one-step choices, decide how candidate-specific rates enter the online floor. Keep the expert proposal, floor and final count distinguishable. If a target needs several additions, do not multiply a single gain by the number of pods. Recompute the layout and Redis contention at each step. An outstanding scale operation should not cause stacked additions.

## How to evaluate

- Preserve existing ARCHES parity and measured cells. Test missing history, two same-count placements, repeated hosts, quota saturation, stale revision, a pending rollout, no feasible host, fixed batch and bundle limits. Missing telemetry must not justify scaling down.
- Start with archived results. Compare the model with adding beside Redis and repeating the last rate at the same layout. Report missed throughput against the faster measured option, correct choices, gain error and forecast coverage. Do not infer counterfactual results for placements with no measurement.
- The six recorded comparisons give **5/6 for both the model and the local rule**. The light workload with Redis on A is a regression case. No superiority has been established.
- Run `go test ./...` and `go vet ./...` with a compatible Go toolchain. Validate any Kubernetes behavior in a separate test namespace when the owner schedules that step. Keep Observe as the default. Changing replica counts alone cannot enforce placement.
- A later closed-loop study needs explicit actuation design, permissions, rollback and a fair comparison at equal offered load. Include startup time, queue delay, late or rejected jobs and pod-seconds. Keep cross-cluster forwarding and arrival forecasting outside this slice.

Update [the task log](todo.md) with the agreed next step. Do not start by retraining ARCHES, editing the paper or reopening the calibration experiments.
