# Whisper on Jetson

This Constellation example runs a new Redis Streams consumer with OpenAI Whisper
Small on CUDA. It uses the lab's existing ARM64 image for the installed Python
libraries and /models/whisper/small.pt. The worker code is mounted from a
ConfigMap and overrides the image entrypoint.

## Setup

Start in the repository root with the Consumer CRD installed and a disposable
namespace containing the Observe agent. Use redis.yaml only in an empty lab namespace. The lab
manifest selects agx15, the nvidia runtime and one full GPU per pod. Change
the registry, node selection and model path as needed. For two Jetsons use
two-nodes.yaml as a strategic patch after creating the single worker.

```sh
NS=constellation-whisper
kubectl -n "$NS" apply -f examples/whisper/redis.yaml
kubectl -n "$NS" create configmap whisper-code --from-file=examples/whisper/worker.py
kubectl -n "$NS" apply -f examples/whisper/deployment.yaml
kubectl -n "$NS" apply -f examples/whisper/consumer.yaml
kubectl -n "$NS" rollout status deploy/whisper
kubectl -n "$NS" port-forward svc/redis 16379:6379
```

In another terminal with redis-py installed, submit a Turkish clip of at most
30 seconds. Convert it to mono PCM16 at 16 kHz first.

```sh
ffmpeg -i input.wav -ac 1 -ar 16000 -c:a pcm_s16le clip.wav
REDIS_URL=redis://localhost:16379 python3 examples/whisper/submit.py clip.wav
```

The worker reads speech-tr in group whisper, batch one. It saves results in
speech-tr:whisper:results by input ID and acknowledges in the same Redis script.
Unfinished messages become eligible for reclaim after five minutes. Malformed
input produces a terminal error result. ACK throughput includes these errors.
Inspect transcripts before measuring speed. This disposable lab retains all
audio and text in plaintext Redis. Use synthetic data only and remove the test
namespace after use. There is no production retention or access-control setup.

## Benchmark

Start with one transcribed sample in a fresh stream. The benchmark repeats
the first sample 20 times per worker and counts completed results including
transport and drain time. Confirm both workers contribute in the output.
The GPU workload uses measured throughput only. The TestApp CPU forecast
and its calibration scripts do not apply.

```sh
kubectl -n "$NS" exec -i deploy/whisper -- env REPLICAS=1 python3 - < examples/whisper/benchmark.py
kubectl -n "$NS" patch deploy whisper --type=strategic --patch-file examples/whisper/two-nodes.yaml
kubectl -n "$NS" rollout status deploy/whisper
kubectl -n "$NS" exec -i deploy/whisper -- env REPLICAS=2 python3 - < examples/whisper/benchmark.py
```
