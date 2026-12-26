# Redis Streams and RabbitMQ on two Kubernetes clusters

26 December 2026 · Constellation · agent in Observe mode

The home application ran on the amd64 PC in `k3s-pc`. The helper ran on `agx12` in the
`agx15` Jetson cluster. This is a new paired workload, independent of the older README experiments.

## Results

| Run | Broker | PC | Jetson | Missing | Duplicates | Over 2 s | p50 ms | p95 ms | p99 ms | Last ACK (s) | PC / Jetson broker CPU (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| rd1 | Redis | 14400 | 0 | 0 | 0 | 90.069% | 10103.32 | 18628.74 | 19325.8 | 79.5 | unmeasured |
| mq1 | RabbitMQ | 14400 | 0 | 0 | 0 | 91.389% | 11568.3 | 20690.57 | 21365.79 | 81.533 | unmeasured |
| mq2 | RabbitMQ | 10409 | 3991 | 0 | 0 | 0.0% | 32.14 | 139.89 | 183.77 | 60.153 | 4.733 / 4.335 |
| rd2 | Redis | 10755 | 3645 | 0 | 0 | 0.0% | 28.51 | 117.48 | 162.13 | 60.082 | 1.393 / 1.531 |
| rd3 | Redis | 10742 | 3658 | 0 | 0 | 0.0% | 28.59 | 117.91 | 165.9 | 60.029 | 1.414 / 1.548 |
| mq3 | RabbitMQ | 10399 | 4001 | 0 | 0 | 0.0% | 32.45 | 128.09 | 172.75 | 60.064 | 4.812 / 4.486 |

Run 1 used only the PC. Runs 2 and 3 allowed forwarding. The table follows execution order.
Each run sent 14,400 messages. Totals and percentiles use the first completion for each unique ID.
Durations start at the first publication attempt. See [the full measurements](rabbitmq-redis-runs.csv).
The CPU columns measure the broker containers only. They cover publication through the polling
interval in which the queue drained. CPU includes broker background work and monitoring.
The two machines use different processors, so CPU seconds are most comparable within one column.

## Method

- One home producer and one worker per participating site for the active broker.
  Each worker handled one message at a time, waited 5 ms, then acknowledged it.
  The payload was 256 bytes with run ID, sequence and producer timestamp.
- The producer targeted 240 messages/s for 60 s. Run-level publication spans and one-second
  counts are in the accompanying CSV. Baseline order was Redis then RabbitMQ.
  The four assisted runs used RabbitMQ, Redis, Redis, RabbitMQ.
- Both brokers had a two-core CPU limit and a 1 GiB memory limit per site.
  Redis 7.4.12 used Streams, explicit XACK and AOF every second. RabbitMQ 4.4.2 used a durable queue,
  persistent messages, publisher confirmations, manual ACK and prefetch 1.
  Durability and delivery semantics differ between protocols.
- Both agents used the same existing seed1 model. Kubernetes replicas were held fixed.
  ARCHES recommendations were observed but not applied. Manual forwarding used the same
  100 messages/s target over gRPC and a localhost relay through Kubernetes port forwarding.
  The router can take less than the configured rate when home workers drain the ready queue.
  This measures the real transfer path, without automatic hub allocation or replica changes.
- Completion was recorded after the worker ACK call returned. This includes client and processing
  time. The metric does not guarantee durable storage after a crash.
- RabbitMQ's node profiler independently read pod cgroup usage and queue ACKs. The comparative
  CPU columns use the same direct cgroup v2 usage_usec readings for both brokers.

## Cluster verification

Both RabbitMQ profilers emitted live CPU samples. For example, a ten-second helper window
reported 612 ACKs and 0.073 average cores. The worker placement, broker pods and monitored
workloads were isolated in the temporary namespace `cst-bench-2612`. The final broker checks
found zero ready and unacknowledged RabbitMQ messages and zero pending entries and lag
in both Redis groups. The helper Redis group recorded 7,303 entries, matching the worker IDs.

## Timing uncertainty

The helper clock was ahead by an estimated 2435.3 ms. Sensitivity range 2419.4 to 2451.2 ms.
For each host, the timestamp returned by a worker was bracketed by the local send and receive
times over 40 repeated HTTP requests on a persistent connection. The analysis uses the envelope
of the relative offset intervals across calibration rounds. Fresh connections produced asymmetric
delays and were excluded. The same correction was applied retrospectively to the first assisted run.
The range below varies only that offset, not run-to-run variation.

| Run | p95 range (ms) | Maximum latency at least favorable offset (ms) | Late messages at either endpoint |
|---|---:|---:|---:|
| mq2 | 124.0–155.8 | 236.7 | 0 / 0 |
| rd2 | 101.6–133.4 | 246.4 | 0 / 0 |
| rd3 | 102.0–133.8 | 268.4 | 0 / 0 |
| mq3 | 112.2–144.0 | 230.3 | 0 / 0 |

## Limits

This small controlled comparison has one baseline and two assisted runs per broker.
It measures this topology, tunnel, payload and processing delay. It cannot establish
a general performance ranking, maximum sustainable capacity or an advantage of one policy.
A zero count of missing and repeated IDs covers the observation period only.
No broker failure, network partition or worker restart was injected.

## Comparison

- Redis averaged 117.7 ms p95 across two assisted runs. The helper processed 7,303 of 28,800 messages. Mean broker CPU seconds per run were 1.40 at home and 1.54 on the helper.
- RabbitMQ averaged 134.0 ms p95 across two assisted runs. The helper processed 7,992 of 28,800 messages. Mean broker CPU seconds per run were 4.77 at home and 4.41 on the helper.

Both brokers met the two-second objective with the helper. Differences in helper load, queue semantics and measurement uncertainty limit the interpretation of the latency gap.
