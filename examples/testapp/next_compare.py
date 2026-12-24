#!/usr/bin/env python3
"""Compare status.nextWorker with what really happens (test only, agx15).

Needs `next_worker.sh up`. Records the forecasts for one consumer first, then adds a second
consumer on each candidate node in turn and measures the throughput with a full queue. Pods are
bound to nodes by hand, so the Deployment revision stays the same and no node is cordoned.
"""
import json
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

CONTEXT, NS, APP, SCHEDULER = "agx15", "constellation-next", "testconsumer", "manual-next"
FEED = """
import json, redis, sys, time
r = redis.Redis(host="redis")
fill = r.register_script('''local q=redis.call('XLEN','testapp')
for i=1,math.min(400,math.max(0,6000-q)) do redis.call('XADD','testapp','*','total_tokens','200') end
return q''')
acked = lambda: int(r.hget("testapp:metrics", "acked") or 0)
start, first, low = time.monotonic(), None, 6000
while time.monotonic() < start + float(sys.argv[1]):
    q = fill()
    if time.monotonic() > start + 10:
        first = first or (time.monotonic(), acked())
        low = min(low, q)
    time.sleep(0.017)
print(json.dumps(dict(rate=(acked() - first[1]) / (time.monotonic() - first[0]), low=low)))
"""


LOST = ("connection refused", "was refused", "Unable to connect", "EOF", "i/o timeout", "TLS handshake timeout", "connection reset")


def k(*args, data=None, retry=None):
    """Runs kubectl. Reopens the SSH tunnel and repeats the call if the connection was lost; an exec
    is only repeated if the caller says so."""
    retry = args[0] != "exec" if retry is None else retry
    for attempt in range(10):
        p = subprocess.run(["kubectl", "--context", CONTEXT, "-n", NS, *args], text=True, input=data, capture_output=True)
        if not p.returncode:
            return p.stdout
        if not retry or not any(s in p.stderr for s in LOST):
            break
        time.sleep(2)
        subprocess.run([str(Path(__file__).resolve().parents[2] / "tunnel.sh")], capture_output=True)
    sys.exit(f"kubectl {' '.join(args)[:200]}: {p.stderr.strip()}")


def pods():
    items = json.loads(k("get", "pods", "-l", f"app={APP}", "-o", "json"))["items"]
    return [p for p in items if not p["metadata"].get("deletionTimestamp")]


def settle(hosts):
    """Binds waiting pods until exactly these hosts run one ready consumer each (a host may repeat)."""
    for _ in range(90):
        all_pods, missing = pods(), sorted(hosts)
        manual = [p for p in all_pods if p["spec"].get("schedulerName") == SCHEDULER]
        for p in manual:
            if p["spec"].get("nodeName") in missing:
                missing.remove(p["spec"]["nodeName"])
        for p in manual:
            if not p["spec"].get("nodeName") and missing:
                name = p["metadata"]["name"]
                body = {"apiVersion": "v1", "kind": "Binding", "metadata": {"name": name, "namespace": NS},
                        "target": {"apiVersion": "v1", "kind": "Node", "name": missing.pop()}}
                k("create", "--raw", f"/api/v1/namespaces/{NS}/pods/{name}/binding", "-f", "-", data=json.dumps(body))
        ready = [p for p in all_pods if any(c["type"] == "Ready" and c["status"] == "True"
                                            for c in p["status"].get("conditions", []))]
        if sorted(p["spec"].get("nodeName", "") for p in all_pods) == sorted(hosts) and len(ready) == len(hosts):
            return
        time.sleep(1)
    sys.exit(f"consumers did not become ready on {hosts}")


def measure(seconds):
    before = sorted(p["metadata"]["uid"] for p in pods())
    out = json.loads(k("exec", "-i", "feeder", "--", "python3", "-", str(seconds), data=FEED))
    if before != sorted(p["metadata"]["uid"] for p in pods()) or out["low"] < 100:
        sys.exit(f"unusable measurement: pods changed or the queue ran low ({out})")
    return out["rate"]


def main():
    base = pods()[0]["spec"]["nodeName"]
    print(f"one consumer on {base}; recording forecasts (about 2 minutes)", flush=True)
    k("patch", "deployment", APP, "-p", json.dumps({"spec": {"replicas": 1, "template": {"spec": {
        "schedulerName": SCHEDULER, "terminationGracePeriodSeconds": 4}}}}))
    time.sleep(3)
    settle([base])
    first = measure(90)
    advice = json.loads(k("get", "consumers.constellation.io", APP, "-o", "json"))["status"].get("nextWorker", {})
    forecasts = {c["node"]: c["forecastMsgPerSec"] for c in advice.get("candidates", []) if "forecastMsgPerSec" in c}
    if not forecasts:
        sys.exit(f"no forecasts: {json.dumps(advice)}")

    rows = []
    for host, forecast in sorted(forecasts.items()):
        k("scale", "deployment", APP, "--replicas=2")
        settle([base, host])
        rows.append(dict(node=host, forecast=forecast, measured=measure(40)))
        print(f"  second consumer on {host}: forecast {forecast:.0f}, measured {rows[-1]['measured']:.0f}", flush=True)
        newest = max(pods(), key=lambda p: (p["metadata"]["creationTimestamp"], p["spec"]["nodeName"] == host))
        k("annotate", "pod", newest["metadata"]["name"], "controller.kubernetes.io/pod-deletion-cost=-1")
        k("scale", "deployment", APP, "--replicas=1")
        settle([base])
    last = measure(40)

    print(f"\n{'node':8} {'forecast':>9} {'measured':>9} {'error':>7} {'gain fc':>8} {'gain':>8}")
    for r in rows:
        print(f"{r['node']:8} {r['forecast']:9.0f} {r['measured']:9.0f} {100 * (r['forecast'] / r['measured'] - 1):6.0f}% "
              f"{r['forecast'] - first:8.0f} {r['measured'] - first:8.0f}")
    print(f"one consumer: {first:.0f} before, {last:.0f} after")
    print(f"best node: advised {advice.get('bestNode')}, measured {max(rows, key=lambda r: r['measured'])['node']}")
    out = Path(__file__).resolve().parents[2] / "research/results" / f"next_worker_{datetime.now():%Y%m%d-%H%M}.json"
    out.write_text(json.dumps(dict(base=base, before=first, after=last, rows=rows, advice=advice), indent=1))
    print("saved", out)


if __name__ == "__main__":
    main()
