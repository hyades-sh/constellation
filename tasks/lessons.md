# Lessons

- **Test on real clusters, never fake ones (20 Dec 2026).** Do not use client-go fake clientsets
  or simulated clusters for code that talks to Kubernetes; the user has real clusters (k3s,
  Jetsons) and tests are run there. Plain unit tests are fine for pure calculations that do not
  touch Kubernetes (e.g. "does this pod fit on this node").

## Think general, not one cluster (21 Dec 2026)
agx15 is only a test cluster. Design for any user's cluster and app. Never use numbers measured on
one device (e.g. the seed1 capacity table) as if they held elsewhere.

## ARCHES chooses worker counts (24 Dec 2026)
Also for work from other clusters. Do not propose or add another rule for it because one run used more
workers than needed. Report the number and go on.

## Ask the owner what he knows (24 Dec 2026)
Where machines stand and how they are reached is one question to the owner, not a test script. agx15 is in the
lab, reached by VPN plus SSH tunnel. k3s-pc is at his home. Neither is public. Only his Mac reaches both.
