#!/usr/bin/env python3
"""Does part of the work leave cluster A, and does every message get done? (test only)

  python3 examples/testapp/forward.py      about 7 minutes

Needs `forward.sh up`. A receives 1500 msg/s for 3 minutes. After 30 s it forwards 1000 msg/s to B. After
80 s the agent of B is switched off for 30 s. Every message has a number, the workers record it.
"""
import base64
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import next_compare

A, B = "constellation-next", "constellation-remote"
CONTEXT = {A: os.environ.get("A_CONTEXT", "agx15"), B: "agx15"}
APP = "testconsumer-auto"
STREAM = f"constellation:{A}/{APP}"
RATE, FORWARD, SECONDS = 1500, 1000, 180

FEED = """
import json, redis, sys, time
rate, seconds = float(sys.argv[1]), float(sys.argv[2])
r = redis.Redis(host="redis")
add = r.register_script('''for i=0,ARGV[2]-1 do redis.call('XADD','testapp','*','total_tokens','200','n',ARGV[1]+i) end''')
start, sent = time.monotonic(), 0
while sent < int(rate * seconds):
    n = min(int(rate * min(time.monotonic() - start, seconds)) - sent, 2000)
    if n > 0:
        add(args=[sent, n])
        sent += n
    time.sleep(0.02)
print(sent)
"""


def k(ns, *args, data=None, retry=True):
    next_compare.CONTEXT, next_compare.NS = CONTEXT[ns], ns
    return next_compare.k(*args, data=data, retry=retry)


def redis(ns, *args):
    host = "deploy/redis" if ns == A else "deploy/constellation-redis"
    return k(ns, "exec", host, "--", "redis-cli", "--raw", *args).strip()


def clean(ns, deployment, stream):
    k(ns, "scale", "deployment", deployment, "--replicas=0")
    while json.loads(k(ns, "get", "pods", "-l", "app=" + deployment, "-o", "json"))["items"]:
        time.sleep(1)
    redis(ns, "DEL", stream, *(f"{stream}:{x}" for x in ("seen", "metrics", "latency_hist", "constellation")))
    k(ns, "scale", "deployment", deployment, "--replicas=1")
    k(ns, "rollout", "status", "deployment/" + deployment, "--timeout=120s")


def forward(rate):
    k(A, "annotate", "--overwrite", "consumers.constellation.io", APP, f"constellation.io/forward-per-second={rate}")


def numbers(ns, stream):
    host = "deploy/redis" if ns == A else "deploy/constellation-redis"
    raw = k(ns, "exec", host, "--", "sh", "-c", f"redis-cli --raw GET '{stream}:seen' | head -c -1 | base64 -w0")
    bits = base64.b64decode(raw)
    return {8 * i + j for i, byte in enumerate(bits) for j in range(8) if byte & (128 >> j)}


def late(ns, stream):
    rows = redis(ns, "HGETALL", stream + ":latency_hist").split()
    return sum(int(v) for b, v in zip(rows[::2], rows[1::2]) if int(b) > 13)  # bucket 13 ends at 2 s


def main():
    for name in ("testconsumer", "testconsumer-k8s"):
        if k(A, "get", "deployment", name, "--ignore-not-found"):
            k(A, "scale", "deployment", name, "--replicas=0")
    forward(0)
    k(B, "scale", "deployment", "constellation-agent", "--replicas=1")
    k(B, "rollout", "status", "deployment/constellation-agent", "--timeout=120s")
    clean(A, APP, "testapp")
    clean(B, "testconsumer-remote", STREAM)
    k(A, "exec", "-i", "feeder", "--", "sh", "-c", "rm -f /tmp/out; cat > /tmp/feed.py", data=FEED)
    k(A, "exec", "feeder", "--", "sh", "-c",
      f"(nohup python3 /tmp/feed.py {RATE} {SECONDS} > /tmp/part 2> /tmp/err && mv /tmp/part /tmp/out) > /dev/null 2>&1 < /dev/null &",
      retry=False)
    start, steps = time.monotonic(), [
        (30, f"forward {FORWARD} msg/s to B", lambda: forward(FORWARD)),
        (80, "agent of B switched off", lambda: k(B, "scale", "deployment", "constellation-agent", "--replicas=0")),
        (110, "agent of B switched on", lambda: k(B, "scale", "deployment", "constellation-agent", "--replicas=1"))]
    trace, shown = [], 0
    print(f"{'s':>4} {'A waiting':>10} {'A done':>8} {'left A':>8} {'B waiting':>10} {'B done':>8}   workers A, B", flush=True)
    while True:
        t = time.monotonic() - start
        if steps and t >= steps[0][0]:
            _, text, action = steps.pop(0)
            action()
            print(f"{t:4.0f} -- {text}", flush=True)
            continue
        workers = [k(ns, "get", "deployment", d, "-o", "jsonpath={.status.readyReplicas}") or "0" for ns, d in ((A, APP), (B, "testconsumer-remote"))]
        row = [round(t), *(int(redis(*q) or 0) for q in ((A, "XLEN", "testapp"), (A, "HGET", "testapp:metrics", "acked"),
               (A, "HGET", "testapp:constellation", "forwarded"), (B, "XLEN", STREAM), (B, "HGET", STREAM + ":metrics", "acked")))]
        trace.append(row + workers)
        done = k(A, "exec", "feeder", "--", "sh", "-c", "cat /tmp/out 2>/dev/null || true").strip()
        if t >= shown or done and row[1] == row[4] == 0:
            shown = t + 10
            print(f"{row[0]:4} {row[1]:10} {row[2]:8} {row[3]:8} {row[4]:10} {row[5]:8}   {', '.join(workers)}", flush=True)
        if done and row[1] == row[4] == 0:
            break
        if t > SECONDS + 300:
            print("not everything was done 5 minutes after the last message")
            break
        time.sleep(2)
    forward(0)
    sent = int(done or 0)
    if not sent:
        sys.exit("the load generator failed: " + k(A, "exec", "feeder", "--", "sh", "-c", "cat /tmp/err"))
    a, b = numbers(A, "testapp"), numbers(B, STREAM)
    result = dict(sent=sent, only_a=len(a - b), only_b=len(b - a), both=len(a & b), lost=sent - len((a | b) & set(range(sent))),
                  late_a=late(A, "testapp"), late_b=late(B, STREAM), trace=trace)
    print(f"\nsent {sent} | done in A {len(a)}, in B {len(b)} | done twice {result['both']} | LOST {result['lost']}")
    print(f"later than 2 s: A {result['late_a']}, B {result['late_b']}")
    for ns, name in ((A, APP), (B, "testconsumer-remote")):
        k(ns, "scale", "deployment", name, "--replicas=0")
    path = Path(__file__).resolve().parents[2] / "research/results" / f"forward_{datetime.now():%Y%m%d-%H%M}.json"
    path.write_text(json.dumps(result))
    print("saved", path)


if __name__ == "__main__":
    main()
