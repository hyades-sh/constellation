#!/usr/bin/env python3
"""Is A with the hub better than A alone? (test only, two real clusters, about 20 minutes)

  python3 examples/testapp/hub.py [FACTOR]      default 1.05

Needs `joined.sh up`: A = k3s-pc, B and the hub = agx15. A has two workers and no space for more. First their limit is
measured. Then A gets FACTOR times that for 3 minutes, once without and once with the hub. Every message has a number,
the workers record it, so lost and repeated ones are known. The hub can only help as far as B has the capacity: choose
FACTOR for the pair of clusters. The application is not in B, its agent has to install it during the run.
"""
import base64
import json
import subprocess
import sys
import time
from pathlib import Path

A, B = "constellation-next", "constellation-remote"
CONTEXT = {A: "k3s-pc", B: "agx15"}
QUEUE = {A: "deploy/redis", B: "deploy/constellation-redis"}
APP = "testconsumer"
STREAM = {A: "testapp", B: f"constellation:{A}/{APP}"}
COPY = ("-l", "constellation.io/copy=true")  # what the agent of B installed
SECONDS = 180
LOST = ("connection refused", "was refused", "Unable to connect", "EOF", "i/o timeout", "TLS handshake timeout", "connection reset")

FEED = """
import redis, sys, time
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
FLOOD = """
import redis, time
r = redis.Redis(host="redis")
fill = r.register_script('''for i=1,math.min(400,math.max(0,6000-redis.call('XLEN','testapp'))) do redis.call('XADD','testapp','*','total_tokens','200') end''')
end = time.monotonic() + 60
while time.monotonic() < end:
    fill()
    time.sleep(0.017)
"""


def k(ns, *args, data=None, retry=True):
    """Runs kubectl. Reopens the tunnel to agx15 and repeats the call if the connection was lost."""
    for _ in range(10):
        p = subprocess.run(["kubectl", "--context", CONTEXT[ns], "-n", ns, *args], text=True, input=data, capture_output=True)
        if not p.returncode:
            return p.stdout
        if not retry or not any(s in p.stderr for s in LOST):
            break
        time.sleep(2)
        subprocess.run([str(Path(__file__).resolve().parents[2] / "tunnel.sh")], capture_output=True)
    sys.exit(f"kubectl {' '.join(args)[:200]}: {p.stderr.strip()}")


def redis(ns, *args):
    return k(ns, "exec", QUEUE[ns], "--", "redis-cli", "--raw", *args).strip()


def numbers(ns):
    """The numbers of all messages that the workers of a cluster did."""
    raw = k(ns, "exec", QUEUE[ns], "--", "sh", "-c", f"redis-cli --raw GET '{STREAM[ns]}:seen' | head -c -1 | base64 -w0")
    return {8 * i + j for i, byte in enumerate(base64.b64decode(raw)) for j in range(8) if byte & (128 >> j)}


def late(ns):
    rows = redis(ns, "HGETALL", STREAM[ns] + ":latency_hist").split()
    return sum(int(v) for b, v in zip(rows[::2], rows[1::2]) if int(b) > 13)  # bucket 13 ends at 2 s


def workers():
    a = k(A, "get", "deployment", APP, "-o", "jsonpath={.status.readyReplicas}")
    b = json.loads(k(B, "get", "deployment", *COPY, "-o", "json"))["items"]
    return int(a or 0), sum(d["status"].get("readyReplicas", 0) for d in b)


def waiting(ns):
    return int(redis(ns, "XLEN", STREAM[ns]) or 0)


def left():
    return int(redis(A, "HGET", "testapp:constellation", "forwarded") or 0)


def remove_copies():
    k(B, "delete", "consumers.constellation.io,deployment", *COPY, "--ignore-not-found")
    while json.loads(k(B, "get", "pods", *COPY, "-o", "json"))["items"]:
        time.sleep(1)
    redis(B, "DEL", STREAM[B], *(f"{STREAM[B]}:{x}" for x in ("seen", "metrics", "latency_hist")))


def hub(on):
    k(B, "scale", "deployment", "constellation-hub", f"--replicas={int(on)}")
    if on:
        k(B, "rollout", "status", "deployment/constellation-hub", "--timeout=120s")


def feed(program, *args):
    k(A, "exec", "-i", "feeder", "--", "sh", "-c", "rm -f /tmp/out /tmp/err; cat > /tmp/feed.py", data=program)
    k(A, "exec", "feeder", "--", "sh", "-c",
      f"(nohup python3 /tmp/feed.py {' '.join(map(str, args))} > /tmp/part 2> /tmp/err && mv /tmp/part /tmp/out) > /dev/null 2>&1 < /dev/null &",
      retry=False)


def limit():
    """What the two workers of A do with a full queue."""
    feed(FLOOD)
    rate = 0
    for _ in range(28):
        time.sleep(2)
        s = json.loads(k(A, "get", "consumers.constellation.io", APP, "-o", "json")).get("status", {})
        n = s.get("nextWorker", {})
        if s.get("readyReplicas") == 2 and n.get("currentSource") == "Measured":
            rate = n["currentMsgPerSec"]
    while waiting(A):
        time.sleep(2)
    if not rate:
        sys.exit(f"the limit of A was not measured: {json.dumps(s)[:1000]}")
    print(f"A does {rate:.0f} msg/s")
    return rate


def run(name, rate):
    print(f"\n{name}: {rate} msg/s for {SECONDS} s\n{'s':>4} {'A waiting':>10} {'left A':>8} {'B waiting':>10}   workers A, B", flush=True)
    for ns in (A, B):
        redis(ns, "DEL", STREAM[ns] + ":seen", STREAM[ns] + ":latency_hist")
    before = left()
    feed(FEED, rate, SECONDS)
    start, shown, done, last, work = time.monotonic(), 0, "", 0, 0
    while True:
        t = time.monotonic() - start
        ready, a, b = workers(), waiting(A), waiting(B)
        work, last = work + (t - last) * sum(ready), t
        done = done or k(A, "exec", "feeder", "--", "sh", "-c", "cat /tmp/out 2>/dev/null || true").strip()
        finished = done and a == b == 0
        if t >= shown or finished:
            shown = t + 15
            print(f"{t:4.0f} {a:10} {left() - before:8} {b:10}   {ready[0]}, {ready[1]}", flush=True)
        if finished or t > SECONDS + 400:
            break
        time.sleep(2)
    if not done:
        sys.exit("the load generator failed: " + k(A, "exec", "feeder", "--", "sh", "-c", "cat /tmp/err"))
    in_a, in_b, sent = numbers(A), numbers(B), int(done)
    return dict(name=name, sent=sent, a=len(in_a), b=len(in_b), twice=len(in_a & in_b), lost=len(set(range(sent)) - in_a - in_b),
                late=late(A) + late(B), after=t, work=work)


def main():
    factor = float(sys.argv[1]) if len(sys.argv) > 1 else 1.05
    hub(False)
    remove_copies()
    print("measuring A", flush=True)
    load, runs = round(factor * limit()), []
    for name, on in (("A alone", False), ("with hub", True)):
        hub(on)
        time.sleep(75)  # without the hub the agents forget its last orders after a minute
        if on and (log := k(B, "logs", "deployment/constellation-hub", "-c", "hub")).count(" joined, ") < 2:
            sys.exit("not both clusters are connected to the hub:\n" + log)
        runs.append(run(name, load))
    print("\nhub:\n" + k(B, "logs", "deployment/constellation-hub", "-c", "hub"))
    print(f"{'':10} {'sent':>8} {'in A':>8} {'in B':>8} {'LOST':>6} {'twice':>6} {'later than 2 s':>16} {'all done after':>15} {'worker-seconds':>15}")
    for r in runs:
        print(f"{r['name']:10} {r['sent']:8} {r['a']:8} {r['b']:8} {r['lost']:6} {r['twice']:6} {r['late']:8} ({r['late'] / r['sent']:4.0%}) {r['after']:13.0f} s {r['work']:15.0f}")
    remove_copies()


if __name__ == "__main__":
    main()
