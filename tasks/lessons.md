# Lessons

## Test on real clusters, never fake ones (20 Dec 2026)
Do not use client-go fake clientsets or simulated clusters for code that talks to Kubernetes; the user has real
clusters (k3s, Jetsons) and tests are run there. Plain unit tests are fine for pure calculations that do not touch
Kubernetes (e.g. "does this pod fit on this node").

## Think general, not one cluster (21 Dec 2026)
agx15 is only a test cluster. Design for any user's cluster and app. Never use numbers measured on
one device (e.g. the seed1 capacity table) as if they held elsewhere.

## ARCHES chooses worker counts (24 Dec 2026)
Also for work from other clusters. Do not propose or add another rule for it because one run used more
workers than needed. Report the number and go on.

## Ask the owner what he knows (24 Dec 2026)
Where machines stand and how they are reached is one question to the owner, not a test script. agx15 is in the
lab, reached by VPN plus SSH tunnel. k3s-pc is at his home. Neither is public. Only his Mac reaches both.

## Do not narrow the product to one use (25 Dec 2026)
Constellation moves any queue work. GPU, images or video are examples, not the target. CPU with short messages was tried and
works: do not present it as unfinished. Say which users a proposed change is for.

## Real Jetson GPU details (25 Dec 2026)
- Inside unprivileged containers, `/proc/device-tree/model` is masked. Read GPU chip identity from
  `/sys/devices/gpu.0/uevent` (JetPack 5) or `/sys/devices/platform/gpu.0/uevent` (JetPack 6, `OF_NAME` / `OF_COMPATIBLE_0`).
- Do not include `devfreq/*/max_freq` in the GPU model key: thermal throttling shifts it dynamically (e.g. 1377 -> 1339 MHz)
  and splits one GPU model into multiple keys.
- Deployments often set `nvidia.com/gpu` only in `resources.limits` (not `requests`); always check `limits` as fallback.
- On JetPack 5 Tegra nodes, `nvidia-device-plugin` requires `DEVICE_DISCOVERY_STRATEGY=tegra` (and tolerating `hyades/edge=true:NoSchedule` on `k3s-pc/ubuntu`).
- Cluster notes: `agx12` is JetPack 6 (L4T R36); `agx2`, `agx13`, `agx15` and `k3s-pc/ubuntu` are JetPack 5 (L4T R35).
  Headscale runs at `https://mesh.hyades.sh` (standalone Caddy + Headscale + `constellation-control`).

## Never fake workloads or mislabel metrics (27 Dec 2026)
- Never substitute `time.Sleep` or dummy workloads when testing or demonstrating a GPU/real workload; use actual GPU/compute work or explicitly state what the workload does up front.
- Never label Kubernetes resource requests/allocations (`allocatable - requested`) as live hardware utilization (`% used`). Clearly distinguish Kubernetes quota allocation (`allocated` / `free`) from real hardware load (sysfs/cgroup/NVML).
- Do not repeatedly ask to commit/push while the user is still investigating or fixing an active problem.
