package cli

import (
	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/kube"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"math"
	"strings"
	"testing"
	"time"
)

func fleetFixture() (reading, map[string]nodeReport) {
	s := reading{batch: 5, redisNode: "b", redisID: "redis-one", quota: 1, acked: 12000}
	s.Ready, s.Nodes, s.Identity, s.Revision = 5, "a,a,b,b,b", "orders-five", "uid/1"
	s.PodUIDs = "a/01,a/02,b/03,b/04,b/05"
	reports := map[string]nodeReport{}
	for node, n := range map[string]int{"a": 2, "b": 3} {
		reports[node] = nodeReport{At: time.Now(), Identity: membership(s), MHz: float64(n) * 500, PingMS: .1,
			Interval: &nodeInterval{Pods: n, StartUS: 20000000, EndUS: 30000000, CPU: float64(n), StartACK: 1000, ACK: 10000, Redis: 1, Calls: 12000}}
	}
	return s, reports
}

func TestFivePodCost(t *testing.T) {
	s, reports := fleetFixture()
	if got := strings.Join(s.LocalUIDs("a"), ","); got != "01,02" {
		t.Fatal(got)
	}
	if got := strings.Join(s.LocalUIDs("b"), ","); got != "03,04,05" {
		t.Fatal(got)
	}
	f, err := fleetMeasurement(s, reports)
	if err != nil || f.Acked != 10000 || f.Rate != 1000 || f.WorkerMS != 5 || f.Cost.CPUMS != .5 || f.Cycles != 650000 || f.ServiceMS != .1 || math.Abs(f.Calls-1.2) > 1e-10 {
		t.Fatal(f, err)
	}
	for _, change := range []func(*nodeReport){
		func(r *nodeReport) { r.Identity = "other" },
		func(r *nodeReport) { r.Interval = nil },
		func(r *nodeReport) { r.Interval.Pods-- },
		func(r *nodeReport) { r.Interval.StartUS += 1000000; r.Interval.EndUS += 1000000 },
		func(r *nodeReport) { r.Interval.EndUS -= 500000 },
		func(r *nodeReport) { r.Interval.ACK = 0 },
		func(r *nodeReport) { r.Interval.StartACK = 20000 },
	} {
		_, samples := fleetFixture()
		b := samples["b"]
		change(&b)
		samples["b"] = b
		if _, err := fleetMeasurement(s, samples); err == nil {
			t.Fatalf("accepted partial or mismatched sample %+v", b)
		}
	}
	delete(reports, "a")
	if _, err := fleetMeasurement(s, reports); err == nil {
		t.Fatal("missing node")
	}
}

func TestMultiPodStartup(t *testing.T) {
	s, reports := fleetFixture()
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	obj.SetGeneration(2)
	for name, r := range reports {
		r.Scope = scopeFor(obj, s)
		reports[name] = r
	}
	save := func(status map[string]any) {
		status["nodeSamples"] = reports
		var encoded map[string]any
		if err := decodeField(status, &encoded); err != nil {
			t.Fatal(err)
		}
		obj.Object["status"] = encoded
	}
	get := func() map[string]any { out := map[string]any{}; applyProfile(out, obj, s); return out }
	save(map[string]any{})
	fitted := get()
	if fitted["profileState"] != "Fitted" || fitted["profile"] == nil || fitted["forecastMsgPerSec"] != nil {
		t.Fatal(fitted)
	}
	save(fitted)
	s.Ready = 6
	s.Nodes += ",b"
	s.Identity = "six"
	if out := get(); out["profileState"] != "Ready" || out["forecastMsgPerSec"] == nil {
		t.Fatal(out)
	}
	s.redisID = "new"
	if out := get(); out["fleetProfile"] != nil || out["forecastMsgPerSec"] != nil {
		t.Fatal(out)
	}
	s, reports = fleetFixture()
	s.redisID = ""
	for name, r := range reports {
		r.Scope = scopeFor(obj, s)
		reports[name] = r
	}
	save(map[string]any{})
	if out := get(); out["profileState"] != "CostOnly" || out["costPerMessage"] == nil || out["profile"] != nil {
		t.Fatal(out)
	}
}

func TestFiftyPodCapacity(t *testing.T) {
	tr := newRateTracker(0.1)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	s := reading{Placement: kube.Placement{Ready: 50, Stable: true, Identity: "fifty"}, batch: 5, lag: 5000}
	var acked int64
	// Tick 0: prev, Tick 1: busy start, Tick 2: anchor, Ticks 3..5: 3 intervals (~1100 msg/s).
	deltas := []int64{0, 1100, 1100, 1000, 1200, 1100}
	for i, d := range deltas {
		acked += d
		s.at = now.Add(time.Duration(i) * time.Second)
		s.acked = acked
		tr.observe(s)
		v, ok := tr.rate()
		if ok != (i == len(deltas)-1) || ok && math.Abs(v-1100) > 1e-6 {
			t.Fatalf("tick %d: got %v %v", i, v, ok)
		}
	}
	s.Identity = "other"
	s.at = now.Add(time.Duration(len(deltas)) * time.Second)
	tr.observe(s)
	if _, ok := tr.rate(); ok {
		t.Fatal("stale capacity")
	}
	nodes := make([]string, 50)
	for i := range nodes {
		nodes[i] = "a"
	}
	f := capacity.Fleet{Replicas: 50, Cycles: 500000, Rate: 10000, ServiceMS: .02, Calls: 1.2, WorkerMS: 5}
	p, err := f.FitPlacement(nodes, map[string]capacity.Node{"a": {Curve: []capacity.Point{{MHz: 2000}}, PingMS: .1}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := p.Rate(nodes); err != nil || math.Abs(got-f.Rate) > 1e-5 {
		t.Fatal(got, err)
	}
	f.Rate = 100000
	if _, err = f.FitPlacement(nodes, map[string]capacity.Node{"a": {Curve: []capacity.Point{{MHz: 2000}}, PingMS: .1}}); err == nil {
		t.Fatal("accepted impossible rate")
	}
}

func TestProfileHistoryIsIdempotent(t *testing.T) {
	s, reports := fleetFixture()
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	obj.SetGeneration(2)
	for name, r := range reports {
		r.Scope = scopeFor(obj, s)
		reports[name] = r
	}
	for range 2 {
		if err := unstructured.SetNestedField(obj.Object, map[string]any{}, "status", "nodeSamples"); err != nil {
			t.Fatal(err)
		}
		var values map[string]any
		if err := decodeField(reports, &values); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedMap(obj.Object, values, "status", "nodeSamples"); err != nil {
			t.Fatal(err)
		}
		out := map[string]any{}
		applyProfile(out, obj, s)
		h := out["profileHistory"].(*profileHistory)
		if h.Components.Application.ACK != 10000 {
			t.Fatal(h)
		}
		var enc map[string]any
		if err := decodeField(out, &enc); err != nil {
			t.Fatal(err)
		}
		obj.Object["status"] = enc
	}
	s.redisID = "new"
	out := map[string]any{}
	applyProfile(out, obj, s)
	if out["profileHistory"] != nil {
		t.Fatal("crossed Redis scope")
	}
}
