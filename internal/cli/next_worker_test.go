package cli

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/kube"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Redis is on b; a is slower because its messages wait longer.
func nextFixture() (reading, *profileHistory, map[string]nodeReport) {
	s := reading{batch: 5, redisNode: "b", redisID: "redis", quota: 1}
	s.Ready, s.Nodes = 2, "a,b"
	h := &profileHistory{}
	fit := capacity.PlacementProfile{RedisNode: "b", ServiceMS: .1, Workers: map[string]capacity.Worker{
		"a": {ReferenceMHz: 2000, DelayMS: 2}, "b": {ReferenceMHz: 2000, DelayMS: .2}}}
	h.Components.Observe(capacity.Fleet{Placement: "a,b", Acked: 1000, Cycles: 600000, ServiceMS: .1}, "b", &fit)
	return s, h, map[string]nodeReport{"a": {}, "b": {}, "c": {}}
}

func hosts(names ...string) kube.WorkerFit {
	var f kube.WorkerFit
	for _, n := range names {
		name, reason, _ := strings.Cut(n, "=")
		if reason != "" {
			f.Hosts = append(f.Hosts, kube.HostFit{Node: name, Reason: reason})
			continue
		}
		f.Hosts = append(f.Hosts, kube.HostFit{Node: name, Reason: reason, Room: 1})
	}
	return f
}

func TestNextWorkerPicksTheBestKnownNode(t *testing.T) {
	s, h, reports := nextFixture()
	nodes := strings.Split(s.Nodes, ",")
	fit := hosts("a", "b", "c", "d=node is cordoned")
	fit.Unverified = []string{"topology spread"}
	n := planNextWorker(nodes, s, h, reports, fit, 2000, 9000, upTo(8))
	if n.State != "Evaluated" || n.Best != "b" || !*n.Needed || n.CurrentSource != "Measured" || *n.Current != 2000 || n.Unverified[0] != "topology spread" {
		t.Fatalf("%+v", n)
	}
	a, b, c, d := n.Candidates[0], n.Candidates[1], n.Candidates[2], n.Candidates[3]
	if *b.Forecast <= *a.Forecast || *a.Gain != *a.Forecast-2000 || *b.Gain != *b.Forecast-2000 || b.Source != "mixed history" {
		t.Fatalf("%+v %+v", a, b)
	}
	if math.Abs(*n.Deficit-(9000-*b.Forecast)) > 1e-9 {
		t.Fatal(*n.Deficit)
	}
	if c.Forecast != nil || !strings.HasPrefix(c.Skipped, "capacity unknown: missing route for c") || d.Skipped != "node is cordoned" {
		t.Fatalf("%+v %+v", c, d)
	}
	if strings.Join(nodes, ",") != "a,b" {
		t.Fatal("changed the current placement", nodes)
	}
}

func TestNextWorkerReference(t *testing.T) {
	s, h, reports := nextFixture()
	nodes := []string{"a", "b"}
	n := planNextWorker(nodes, s, h, reports, hosts("a", "b"), 0, 1, upTo(8))
	want, _ := h.Components.Forecast(nodes, "b", 1)
	if n.CurrentSource != "Model" || *n.Current != want.Rate || *n.Needed || *n.Deficit != 0 {
		t.Fatalf("%+v", n)
	}
	// A saturated quota: another worker adds nothing, so there is no best node.
	s.quota = .2
	n = planNextWorker(nodes, s, h, reports, hosts("a", "b"), 2000, 9000, upTo(8))
	if n.Best != "" || n.Message != "no candidate is forecast to add throughput" || *n.Deficit != 7000 || *n.Candidates[1].Gain != 0 {
		t.Fatalf("%+v", n)
	}
}

func TestNextWorkerUnknownIsNotZero(t *testing.T) {
	s, h, reports := nextFixture()
	nodes := []string{"a", "b"}
	n := planNextWorker(nodes, s, nil, reports, hosts("a", "b"), 0, 9000, upTo(8))
	if n.Needed != nil || n.Current != nil || n.Deficit != nil || n.Best != "" || n.Candidates[0].Skipped != "capacity unknown: no capacity history yet" {
		t.Fatalf("%+v", n)
	}
	n = planNextWorker(nodes, s, h, reports, hosts("a=CPU: needs 2000m, 10m free", "b=node is cordoned"), 2000, 9000, upTo(8))
	if n.Message != "one more worker fits on no node" || n.Best != "" || !*n.Needed || *n.Deficit != 7000 {
		t.Fatalf("%+v", n)
	}
	delete(reports, "b")
	n = planNextWorker([]string{"a"}, s, h, reports, hosts("a", "b"), 500, 9000, upTo(8))
	if n.Best != "a" || n.Candidates[1].Skipped != "capacity unknown: no recent profiler report from b" {
		t.Fatalf("%+v", n)
	}
}

// History of another Deployment revision must not reach the candidates.
func TestNextWorkerDropsStaleRevision(t *testing.T) {
	s, reports := fleetFixture()
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	obj.SetGeneration(2)
	store := func(status map[string]any) {
		for name, r := range reports {
			r.Scope, r.At = scopeFor(obj, s), time.Now()
			reports[name] = r
		}
		status["nodeSamples"] = reports
		var encoded map[string]any
		if err := decodeField(status, &encoded); err != nil {
			t.Fatal(err)
		}
		obj.Object["status"] = encoded
	}
	plan := func() nextWorker {
		status := map[string]any{}
		applyProfile(status, obj, s)
		h, _ := status["profileHistory"].(*profileHistory)
		n := planNextWorker(strings.Split(s.Nodes, ","), s, h, reportsFor(obj, s, time.Now()), hosts("a", "b"), 0, 1, upTo(8))
		if h != nil {
			store(status)
		}
		return n
	}
	store(map[string]any{})
	if n := plan(); n.Candidates[0].Forecast == nil || n.Candidates[1].Forecast == nil || n.CurrentSource != "Model" {
		t.Fatalf("%+v", n)
	}
	s.Revision = "uid/2"
	if n := plan(); n.Current != nil || n.Best != "" || n.Candidates[0].Forecast != nil {
		t.Fatalf("used an old revision: %+v", n)
	}
}

func TestNextWorkerKeyIgnoresRates(t *testing.T) {
	s, h, reports := nextFixture()
	plan := func(current float64) string {
		return planNextWorker([]string{"a", "b"}, s, h, reports, hosts("a", "b"), current, 9000, upTo(8)).key()
	}
	if plan(2000) != plan(2010) || plan(2000) == skipNextWorker("beyond the policy range of %d replicas", 8).key() {
		t.Fatal("status key")
	}
}

func upTo(n int) planLimits { return planLimits{min: 1, max: n, settled: math.Inf(1)} }

func TestWorkerPlan(t *testing.T) {
	s, h, reports := nextFixture()
	nodes := []string{"a", "b"}
	plan := func(required float64, max int, fit kube.WorkerFit) workerPlan {
		t.Helper()
		n := planNextWorker(nodes, s, h, reports, fit, 2000, required, upTo(max))
		if n.Plan == nil || n.Plan.Replicas != len(n.Plan.Nodes) {
			t.Fatalf("%+v", n)
		}
		return *n.Plan
	}
	rate := func(hosts ...string) float64 {
		t.Helper()
		f, err := h.Components.Forecast(hosts, "b", 1)
		if err != nil {
			t.Fatal(err)
		}
		return f.Rate
	}
	roomy := hosts("a", "b")
	roomy.Hosts[0].Room, roomy.Hosts[1].Room = 9, 9

	if p := plan(1500, 8, roomy); !p.Meets || strings.Join(p.Nodes, ",") != "a,b" || p.Forecast != 2000 {
		t.Fatalf("enough already: %+v", p)
	}
	// One gain is not multiplied: every step is a forecast of the whole placement.
	want := rate("a", "b", "b", "b")
	if p := plan(want, 8, roomy); !p.Meets || strings.Join(p.Nodes, ",") != "a,b,b,b" || p.Forecast != want {
		t.Fatalf("%+v, want %v", p, want)
	}
	// Node b is full after one more worker, so the next one goes to a.
	if p := plan(want, 4, hosts("a", "b")); p.Meets || strings.Join(p.Nodes, ",") != "a,b,b,a" || p.Message != "limit of 4 workers reached" {
		t.Fatalf("%+v", p)
	}
	s.quota = .2 // Redis is the limit at 2000 msg/s
	if p := plan(9000, 8, roomy); p.Meets || p.Replicas != 2 || p.Message != "no node is forecast to add throughput" {
		t.Fatalf("%+v", p)
	}
	if n := planNextWorker(nodes, s, nil, reports, roomy, 0, 9000, planLimits{min: 1, max: 8, waiting: true}); n.Plan != nil {
		t.Fatalf("messages wait, ARCHES has to decide: %+v", n.Plan)
	}
	if n := planNextWorker(nodes, s, nil, reports, roomy, 0, 9000, upTo(8)); n.Plan.Replicas != 2 || n.Plan.Forecast != 0 || !strings.HasPrefix(n.Plan.Message, "workers keep up") {
		t.Fatalf("workers that keep up at an unknown capacity: %+v", n.Plan)
	}
}

func TestWorkerPlanStopsAtUnmeasuredLayout(t *testing.T) {
	s, _, reports := nextFixture()
	h := &profileHistory{}
	fit := capacity.PlacementProfile{RedisNode: "b", ServiceMS: .1, Workers: map[string]capacity.Worker{
		"a": {ReferenceMHz: 2000, DelayMS: 2}, "b": {ReferenceMHz: 2000, DelayMS: .2}}}
	h.Components.Observe(capacity.Fleet{Placement: "a", Acked: 1000, Cycles: 600000, ServiceMS: .1}, "b", &fit)
	n := planNextWorker([]string{"a"}, s, h, reports, hosts("a", "b"), 300, 500, upTo(8))
	p := n.Plan
	if p == nil || n.Best != "b" || p.Meets || strings.Join(p.Nodes, ",") != "a,b" || p.Forecast < 500 || !strings.HasPrefix(p.Message, "stopped at b: layout not measured") {
		t.Fatalf("%+v %+v", n, p)
	}
}

func TestWorkerPlanRemovesOnlyOnEvidence(t *testing.T) {
	s, h, reports := nextFixture()
	s.Nodes = "a,b,b,b"
	nodes := strings.Split(s.Nodes, ",")
	rate := func(hosts ...string) float64 {
		t.Helper()
		f, err := h.Components.Forecast(hosts, "b", 1)
		if err != nil {
			t.Fatal(err)
		}
		return f.Rate
	}
	plan := func(settled float64, min int) string {
		t.Helper()
		n := planNextWorker(nodes, s, h, reports, hosts("a", "b"), 9000, 1, planLimits{min: min, max: 4, settled: settled})
		if len(n.Candidates) != 0 || n.Message != "limit of 4 workers reached" || !n.Plan.Meets {
			t.Fatalf("%+v", n)
		}
		return strings.Join(n.Plan.Nodes, ",")
	}
	if got := plan(math.Inf(1), 1); got != s.Nodes {
		t.Fatal("removed workers before the demand settled:", got)
	}
	if got := plan(rate("a", "b", "b"), 1); got != "a,b,b" {
		t.Fatal(got)
	}
	// Alone on a or b is another kind of layout and was never measured.
	if got := plan(0, 1); got != "a,b" {
		t.Fatal(got)
	}
	if got := plan(0, 3); got != "a,b,b" {
		t.Fatal("ignored minReplicas:", got)
	}
	delete(reports, "a")
	if n := planNextWorker(nodes, s, h, reports, hosts("a", "b"), 9000, 1, planLimits{min: 1, max: 8}); n.Plan.Replicas != 4 {
		t.Fatalf("removed workers without telemetry: %+v", n.Plan)
	}
}

func TestDemandWindow(t *testing.T) {
	var d demandWindow
	t0 := time.Unix(1000, 0)
	for i := range 40 {
		rate := 100.
		if i == 3 {
			rate = 900
		}
		got := d.add(t0.Add(time.Duration(i)*5*time.Second), rate)
		want := 100.
		if i < 12 {
			want = math.Inf(1)
		} else if i <= 15 {
			want = 900
		}
		if got != want {
			t.Fatalf("sample %d: %v, want %v", i, got, want)
		}
	}
	if len(d) > 14 {
		t.Fatal("window keeps growing", len(d))
	}
}

func TestRecommend(t *testing.T) {
	plan := func(n int, meets bool) *workerPlan { return &workerPlan{Replicas: n, Meets: meets} }
	for _, tc := range []struct {
		name   string
		arches int
		plan   *workerPlan
		want   int
		source string
	}{
		{"fewer planned workers are enough", 5, plan(2, true), 2, "Plan"},
		{"more are needed than ARCHES asks for", 1, plan(3, true), 3, "Plan"},
		{"plan stopped at an unmeasured layout", 5, plan(2, false), 5, "ARCHES"},
		{"unfinished plan already needs more", 1, plan(2, false), 2, "Plan"},
		{"no plan", 4, nil, 4, "ARCHES"},
		{"maxReplicas", 5, plan(7, true), 6, "Plan"},
		{"minReplicas", 1, nil, 2, "ARCHES"},
	} {
		if n, source := recommend(tc.arches, tc.plan, 2, 6); n != tc.want || source != tc.source {
			t.Errorf("%s: %d %s, want %d %s", tc.name, n, source, tc.want, tc.source)
		}
	}
}

// A node that slowed down: the old measurement says enough, the workers are behind now.
func TestPlanTrustsTheCurrentRateWhenBehind(t *testing.T) {
	s, h, reports := nextFixture()
	before := planNextWorker([]string{"a", "b"}, s, h, reports, hosts("a", "b"), 2000, 1500, upTo(8))
	now := planNextWorker([]string{"a", "b"}, s, h, reports, hosts("a", "b"), 900, 1500, upTo(8))
	if n, _ := recommend(1, before.Plan, 1, 8); n != 2 {
		t.Fatal(n)
	}
	if n, source := recommend(1, now.Plan, 1, 8); n != 3 || source != "Plan" {
		t.Fatal(n, source)
	}
}

// Eight workers, but only one worker alone on a was ever measured.
func TestWorkerPlanSkipsUnmeasuredCounts(t *testing.T) {
	s, _, reports := nextFixture()
	h := &profileHistory{}
	fit := capacity.PlacementProfile{RedisNode: "b", ServiceMS: .1, Workers: map[string]capacity.Worker{"a": {ReferenceMHz: 2000, DelayMS: 2}}}
	h.Components.Observe(capacity.Fleet{Placement: "a", Acked: 1000, Cycles: 600000, ServiceMS: .1}, "b", &fit)
	nodes := strings.Split("a,a,a,a,b,b,b,b", ",")
	n := planNextWorker(nodes, s, h, reports, hosts("a", "b"), 9000, 100, planLimits{min: 1, max: 8, settled: 200})
	if got := strings.Join(n.Plan.Nodes, ","); got != "a" {
		t.Fatal(got)
	}
	n = planNextWorker(nodes, s, h, reports, hosts("a", "b"), 9000, 100, planLimits{min: 1, max: 8, settled: 1e6})
	if n.Plan.Replicas != 8 {
		t.Fatalf("%+v", n.Plan)
	}
}

func TestBusyNeedsAQueueNotOneMessage(t *testing.T) {
	at := time.Unix(1000, 0)
	reading := func(acked, lag int64, ready int) (reading, reading) {
		prev, s := reading{at: at, batch: 5}, reading{at: at.Add(time.Second), batch: 5, acked: acked, lag: lag}
		prev.Ready, s.Ready = ready, ready
		return s, prev
	}
	for _, tc := range []struct {
		name       string
		acked, lag int64
		ready      int
		want       bool
	}{
		{"empty queue", 300, 0, 1, false},
		{"one message", 300, 1, 1, false},
		{"a group of 60 at 3000 msg/s is gone in 20 ms", 3000, 60, 3, false},
		{"400 waiting at 3000 msg/s", 3000, 400, 3, true},
		{"one worker behind at 300 msg/s", 300, 50, 1, true},
		{"slow jobs, one waiting per worker", 1, 10, 2, true},
		{"slow jobs, fewer than a batch per worker", 1, 9, 2, false},
	} {
		s, prev := reading(tc.acked, tc.lag, tc.ready)
		if s.busy(prev) != tc.want {
			t.Errorf("%s: %v", tc.name, !tc.want)
		}
	}
}

// A placement whose workers were at their limit is known afterwards, also inside a larger one.
func TestPlanRemembersMeasuredPlacements(t *testing.T) {
	s, _, reports := nextFixture()
	h := &profileHistory{}
	h.remember("a,b", 2500)
	nodes := strings.Split("a,a,b,b,b", ",")
	down := func(settled float64) string {
		n := planNextWorker(nodes, s, h, reports, hosts("a", "b"), 0, 500, planLimits{min: 1, max: 8, settled: settled})
		return strings.Join(n.Plan.Nodes, ",")
	}
	if got := down(2000); got != "a,b" {
		t.Fatal(got)
	}
	if got := down(2600); got != "a,a,b,b,b" {
		t.Fatal("removed workers beyond the measured rate:", got)
	}
	for i := range 2 * maxMeasured {
		h.remember(strings.Repeat("x", i+1), 1)
	}
	h.remember("a,b", 2400)
	if len(h.Measured) != maxMeasured || h.Measured["a,b"] != 2400 {
		t.Fatal(len(h.Measured), h.Measured["a,b"])
	}
}

func TestPlanNextWorkerGPU(t *testing.T) {
	h := &profileHistory{
		GPURates: map[string]float64{
			"NVIDIA Jetson AGX Xavier@1377MHz": 2.0,
			"NVIDIA Jetson Nano@921MHz":        0.5,
			"NVIDIA GeForce RTX 3090":          8.0,
		},
	}
	reports := map[string]nodeReport{
		"agx1":  {GPUModel: "NVIDIA Jetson AGX Xavier@1377MHz"},
		"nano1": {GPUModel: "NVIDIA Jetson Nano@921MHz"},
	}
	fit := kube.WorkerFit{
		NeedsGPU: true,
		Hosts: []kube.HostFit{
			{Node: "agx1", Reason: "GPU: needs 1, 0 free"},
			{Node: "nano1", Room: 1},
			{Node: "pc1", Room: 1, GPUProduct: "NVIDIA GeForce RTX 3090"},
			{Node: "unknown1", Room: 1},
		},
	}
	n := planNextWorker([]string{"agx1"}, reading{batch: 1}, h, reports, fit, 2.0, 6.0, upTo(4))
	if n.State != "Evaluated" || n.Best != "pc1" {
		t.Fatalf("got state=%s best=%s msg=%s", n.State, n.Best, n.Message)
	}
	if n.Plan == nil || !n.Plan.Meets || strings.Join(n.Plan.Nodes, ",") != "agx1,pc1" || n.Plan.Forecast != 10.0 {
		t.Fatalf("unexpected GPU plan: %+v", n.Plan)
	}
	// Node without a known GPU model is skipped cleanly.
	var sawUnknown bool
	for _, c := range n.Candidates {
		if c.Node == "unknown1" && strings.Contains(c.Skipped, "unknown GPU model") {
			sawUnknown = true
		}
	}
	if !sawUnknown {
		t.Fatalf("expected unknown1 to be skipped, candidates=%+v", n.Candidates)
	}
}

func TestGPUModelFrom(t *testing.T) {
	dir := t.TempDir()
	ueventFile := filepath.Join(dir, "uevent")
	if err := os.WriteFile(ueventFile, []byte("DRIVER=gk20a\nOF_NAME=ga10b\nOF_COMPATIBLE_0=nvidia,ga10b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := gpuModelFrom(ueventFile); got != "ga10b" {
		t.Fatalf("got %q, want ga10b", got)
	}
	// JetPack 6 uses generic OF_NAME=gpu and reports the chip in OF_COMPATIBLE_0.
	if err := os.WriteFile(ueventFile, []byte("DRIVER=nvgpu\nOF_NAME=gpu\nOF_COMPATIBLE_0=nvidia,ga10b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := gpuModelFrom(ueventFile); got != "ga10b" {
		t.Fatalf("jetpack 6 fallback: got %q, want ga10b", got)
	}
}
