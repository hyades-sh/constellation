package cli

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/kube"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestPodCPUFiles(t *testing.T) {
	for _, tc := range []struct{ path, data string }{
		{"cpuacct/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podab_cd.slice/cpuacct.usage", "123000\n"},
		{"kubepods/besteffort/podab-cd/cpu.stat", "usage_usec 123\nuser_usec 10\n"},
		{"kubepods.slice/kubepods-podab_cd.slice/cpu.stat", "usage_usec 123\n"},
	} {
		root := t.TempDir()
		f := filepath.Join(root, tc.path)
		if err := os.MkdirAll(filepath.Dir(f), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte(tc.data), 0600); err != nil {
			t.Fatal(err)
		}
		path, err := findCPUCounter(root, "ab-cd")
		if err != nil || path != f {
			t.Fatal(path, err)
		}
		if n, e := cpuNanos(path); e != nil || n != 123000 {
			t.Fatal(n, e)
		}
		if _, err = findCPUCounter(root, "../bad"); err == nil {
			t.Fatal("accepted invalid UID")
		}
	}
}

func TestStreamCommandStats(t *testing.T) {
	reads, acks, err := streamCalls("# Commandstats\r\ncmdstat_xreadgroup:calls=5,usec=21\r\ncmdstat_xadd:calls=121,usec=320\r\ncmdstat_xack:calls=4,usec=7\r\ncmdstat_info:calls=67\r\n")
	if err != nil || reads != 5 || acks != 4 {
		t.Fatal(reads, acks, err)
	}
	if _, _, err := streamCalls("cmdstat_xack:calls=-1"); err == nil {
		t.Fatal("invalid stats")
	}
}

func TestStreamProfileLifecycle(t *testing.T) {
	var spec consumerSpec
	if err := decodeField(map[string]any{"mode": "Observe", "deployment": "orders", "batchSize": 5, "queue": map[string]any{"address": "redis:6379", "stream": "orders", "group": "workers", "dedicatedDeployment": "redis"}}, &spec); err != nil {
		t.Fatal(err)
	}
	o, err := spec.observer("shop")
	if err != nil || o.groupBatch != 5 || o.redisDeploy != "redis" || o.stream != "orders" {
		t.Fatal(o, err)
	}
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	obj.SetGeneration(2)
	s := reading{batch: 5, redisNode: "b", quota: 1, redisID: "redis/0"}
	s.Ready, s.Nodes, s.Identity, s.Revision = 1, "a", "orders-one", "uid/1"
	r := nodeReport{Scope: scopeFor(obj, s), At: time.Now(), MHz: 2000, PingMS: .2, Identity: s.Identity,
		Cost:      &capacity.Cost{CycleMS: .5, CPUMS: .3},
		Reference: &capacity.Reference{Batch: 5, Seconds: 5, CPUSeconds: 3, MHz: 2000, RedisSeconds: .5, Acked: 10000, Calls: 14000}}
	b := nodeReport{Scope: r.Scope, At: r.At, MHz: 1000, PingMS: 1.2}
	store := func(status map[string]any) {
		t.Helper()
		status["nodeSamples"] = map[string]nodeReport{"a": r, "b": b}
		var m map[string]any
		if err := decodeField(status, &m); err != nil {
			t.Fatal(err)
		}
		obj.Object["status"] = m
	}
	get := func(x reading) map[string]any { out := map[string]any{}; applyProfile(out, obj, x); return out }
	store(map[string]any{})
	bad := s
	bad.Identity = "different"
	if get(bad)["learned"] != nil {
		t.Fatal("learned on a replacement pod")
	}
	status := get(s)
	if status["profileState"] != "Ready" || math.Abs(status["forecastMsgPerSec"].(float64)-2000) > 1e-6 {
		t.Fatal(status)
	}
	scaled := s
	scaled.Ready = 2
	scaled.Nodes = "a,b"
	scaled.Identity = "two"
	if get(scaled)["profileState"] != "Ready" {
		t.Fatal("lost reference during scale-up")
	}
	r.Cost = nil
	r.Reference = nil
	store(status)
	if v := get(scaled); v["profileState"] != "Ready" || v["forecastMsgPerSec"].(float64) <= 2000 {
		t.Fatal(v)
	}
	for _, mutate := range []func(*reading){
		func(x *reading) { x.redisID = "new" },
		func(x *reading) { x.redisNode = "a" },
		func(x *reading) { x.quota = .5 },
		func(x *reading) { x.batch = 1 },
		func(x *reading) { x.Revision = "uid/2" },
	} {
		x := scaled
		mutate(&x)
		if get(x)["forecastMsgPerSec"] != nil {
			t.Fatal("accepted obsolete reference", x)
		}
	}
	b.At = time.Now().Add(-5 * time.Minute)
	store(status)
	if got := get(scaled); got["forecastMsgPerSec"] != nil || got["profileState"] != "Partial" {
		t.Fatal(got)
	}
	obj.SetGeneration(3)
	if get(s)["learned"] != nil {
		t.Fatal("accepted wrong generation")
	}
	s.redisID = ""
	s.redisNode = ""
	s.quota = 0
	r.Scope = scopeFor(obj, s)
	r.Cost = &capacity.Cost{CycleMS: 3, CPUMS: 1}
	store(map[string]any{})
	if v := get(s); v["profileState"] != "CostOnly" || v["forecastMsgPerSec"] != nil || v["costPerMessage"] == nil {
		t.Fatal(v)
	}
}

func TestPassiveCostBecomesReference(t *testing.T) {
	var series costSeries
	s := reading{redisID: "redis"}
	s.Identity = "pod1"
	w := costWindow{ACK: 100, MHz: 2000, Actual: capacity.Cost{CycleMS: 100, CPUMS: 30}, reference: capacity.Reference{Batch: 5, Seconds: 10, CPUSeconds: 3, RedisSeconds: .1, MHz: 2000, Acked: 100, Calls: 120}}
	var r nodeReport
	series.record(&r, s, w, false)
	if r.Reference == nil || *r.Reference != w.reference || r.NextCost == nil || *r.NextCost != w.Actual {
		t.Fatal(r)
	}
	s.Identity = "pod2"
	w.Actual = capacity.Cost{CycleMS: 200, CPUMS: 40, GPUMS: 125}
	r = nodeReport{}
	series.record(&r, s, w, true)
	if r.Reference != nil || r.NextCost == nil || *r.NextCost != w.Actual {
		t.Fatal(r)
	}
}

func TestSlowMomentIsForgotten(t *testing.T) {
	h := &profileHistory{}
	if h.exceeded("a,b", 500) != 0 {
		t.Fatal("an unsaturated rate is no measurement of a new placement")
	}
	h.remember("a,b", 140)
	if h.exceeded("a,b", 120) != 0 || h.exceeded("a,b", 400) != 400 || h.exceeded("a", 400) != 0 {
		t.Fatal(h.Measured)
	}
	tr := newRateTracker(0.1)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var acked int64
	for i := range 6 {
		if i > 0 {
			acked += 140
		}
		tr.observe(reading{Placement: kube.Placement{Ready: 1, Stable: true}, batch: 5, at: now.Add(time.Duration(i) * time.Second), acked: acked, lag: 500})
	}
	if got, ok := tr.rate(); !ok || got != 140 {
		t.Fatalf("rateTracker got %v %v, want 140", got, ok)
	}
	// Idle reading pauses the busy stretch without losing the confirmed rate.
	tr.observe(reading{Placement: kube.Placement{Ready: 1, Stable: true}, batch: 5, at: now.Add(6 * time.Second), acked: acked + 50, lag: 0})
	if got, ok := tr.rate(); !ok || got != 140 {
		t.Fatalf("after idle got %v %v, want 140", got, ok)
	}
}
