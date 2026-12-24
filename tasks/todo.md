# Now

- [ ] Try `constellation clusters` and `constellation apps` on real clusters.
      The old test scripts and the test application were removed with examples/ (owner, 24 Dec 2026). They are in git:
      `git checkout 65af22b -- examples`.

# Later

- [ ] Redis with a password (and TLS): the agent connects without one, so an application whose Redis asks for a password
      does not work at all. The Consumer needs a reference to a Secret.
- [ ] Applications that use Secrets or ConfigMaps can go to other clusters. It was closed until the connections were
      encrypted. They are now.
- [ ] Several applications at once, and a third cluster.
- [ ] A volume for constellation-redis that outlives its pod.
- [ ] The change to the web server of lupiso.com is only in the running container. It is lost when that is created anew.
- [ ] Kafka.
- [ ] Capacity of GPU workers in the agent. Today internal/capacity/gpu.go is separate and not used for decisions.
- [ ] Capacity forecasts for placements that were never seen, and for other kinds of applications than the test one.
- [ ] Not now (owner, 24 Dec 2026): Redis waits for the disk after every write (appendfsync always). When the SSD of agx13
      stalls, 2240 msg/s fall to 600. Without waiting it does 6050. Proposal: everysec, and the receiver confirms the disk
      (WAITAOF) before it answers the sender.

# Known limits

- All copies in a cluster share one Redis, so its CPU is counted for each of them.
- A cluster that is still adding workers sends no work away yet, although another one may have ready workers.
- The agent does not move a running worker to a better node.
- From about 2500 msg/s on agx15 the agent takes the ARCHES count of 5, because three workers were never measured. Accepted.

# Done

| Step | Date (Dec 2026) |
|---|---|
| CLI, connection to Kubernetes, node inventory | 20-21 |
| ARCHES decision part in Go, every step of 18 recorded runs identical to Python | 21 |
| Capacity learned from the running work, node profiler | 21-22 |
| Next worker and plan, `mode: Auto`: the agent scales and places by itself | 23-24 |
| Work moves to another cluster (router, receiver), the hub decides how much | 24 |
| The application installs itself in the other cluster | 24 |
| Forecast (TimesFM 2.5), optional | 24 |
| `init`, `token`, `join`, `leave`: certificates, network through Headscale | 24 |
| `clusters`, `apps`, copies without an owner stop (not yet on real clusters) | 24 |
| Repository reduced to the product, old experiments and paper removed | 24 |

Some runs on k3s-pc (home, overloaded) and agx15 (lab, helps), one run each. 0 lost and 0 done twice in all of them:

| Run | Late alone | Late with the hub |
|---|---|---|
| 24 Dec 16:21, SSH tunnel, application already on agx15 | 89% | 1% |
| 24 Dec 17:08, SSH tunnel, application installs itself, agx15 got slow | 87% | 88% |
| 24 Dec 17:45, the same after a fix | 86% | 33% |
| 24 Dec 18:58, a real load curve, hub without / with the forecast | not run | 22% / 1% |
| 24 Dec 21:45, through Headscale, application installs itself | 83% | 19% |

Late means later than 2 s. The full log of all steps is in git: `git show 65af22b:tasks/todo.md`.
