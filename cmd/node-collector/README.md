# Passive Linux node collector

Build from the repository root. Set GOARCH to amd64 for x86 hosts.

    GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -ldflags="-s -w" -o node-collector ./cmd/node-collector

Run on the host as an ordinary user. Omit -rounds to stream until interrupted.

    ./node-collector -rounds 6

Each JSON line covers about five seconds. Policy frequency comes from scaling_cur_freq every 50 ms and can reflect requested frequency. CPUs listed in related_cpus share a policy. Busy percent summarizes 100 ms /proc/stat deltas excluding idle and iowait. The cpu entry covers the entire host. Context switches and optional runqueue wait are window totals. CPU some pressure is the percentage of elapsed time with at least one task waiting for CPU. Memory and CPU thermal zones are sampled each second.

Null counters, absent sensors and zero sample counts mean unavailable. Check sample counts before training. Values describe the host, including other workloads and collector overhead. No per-container throttling is inferred from host counters. The collector does not modify governors, enable scheduler statistics, run benchmarks or persist data.
