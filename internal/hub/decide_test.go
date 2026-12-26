package hub

import (
	"math"
	"testing"

	pb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
)

// home is an application at its limit unless mayAdd > 0: 2 workers do 1000 messages/s.
func home(app string, slo, incoming float64, mayAdd int32) *pb.App {
	return &pb.App{App: app, SloMs: slo, Incoming: incoming, Completed: 1000, Capacity: 1000, Workers: 2, Batch: 5, Fits: 4, MayAdd: mayAdd, Share: 0.05}
}

// remote has one worker that does each messages/s, with room for 7 more.
func remote(app string, each float64) *pb.App {
	return &pb.App{App: app, Remote: true, Capacity: each, Workers: 1, Batch: 5, Fits: 10, MayAdd: 7, Share: 0.05}
}

func cluster(name string, latency map[string]float64, apps ...*pb.App) *pb.Report {
	return &pb.Report{Cluster: name, Address: name + ":7443", LatencyMs: latency, Apps: apps}
}

var reachAll = map[string]float64{"a": 5, "b": 5, "c": 5}

// leaving is the decision without what stays at home.
func leaving(reports []*pb.Report, used map[lane]bool) []Flow {
	var out []Flow
	for _, f := range decide(reports, used, nil) {
		if f.To != f.From {
			out = append(out, f)
		}
	}
	return out
}

func near(a, b float64) bool { return math.Abs(a-b) < 0.01 }

func TestStaysAtHome(t *testing.T) {
	b := cluster("b", nil, remote("x", 500))
	unknown := home("x", 2000, 3000, 0)
	unknown.Capacity = 0
	for name, a := range map[string]*pb.App{
		"enough capacity":    home("x", 2000, 900, 0),
		"can add workers":    home("x", 2000, 1700, 6),
		"capacity not known": unknown,
	} {
		if got := leaving([]*pb.Report{cluster("a", reachAll, a), b}, nil); len(got) != 0 {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

// The home cluster keeps its capacity minus the margin, only the rest leaves. The target learns how much is
// wanted. While it can add workers, those it has get a bit more than they can do. A full one keeps a margin.
func TestOnlyTheRestLeaves(t *testing.T) {
	b := remote("x", 500)
	reports := []*pb.Report{cluster("a", reachAll, home("x", 2000, 2000, 0)), cluster("b", nil, b)}
	got := leaving(reports, nil)
	if len(got) != 1 || got[0].To != "b" || !near(got[0].Wanted, 2000-1000/1.1) || !near(got[0].Rate, 625) {
		t.Fatalf("%+v", got)
	}
	b.MayAdd = 0
	if got := leaving(reports, nil); len(got) != 2 || !near(got[0].Wanted, 500/1.1) || !near(got[0].Rate, 500/1.1) || got[1].To != "" {
		t.Fatalf("%+v", got)
	}
	all := decide([]*pb.Report{cluster("a", reachAll, home("x", 2000, 2000, 0)), cluster("b", nil, remote("x", 500))}, nil, nil)
	if len(all) != 2 || all[0].To != "a" || !near(all[0].Rate+all[1].Wanted, 2000) {
		t.Fatalf("%+v", all)
	}
}

func TestBacklogLeavesToo(t *testing.T) {
	a := home("x", 2000, 900, 0)
	a.Backlog = 6000
	got := leaving([]*pb.Report{cluster("a", reachAll, a), cluster("b", nil, remote("x", 500))}, nil)
	if len(got) != 1 || !near(got[0].Rate, (990+100-1000)/1.1) {
		t.Fatalf("%+v", got)
	}
}

// A target was slow for a moment and its capacity was measured then. While its queue is empty it gets more
// every round. When work waits, the measurement counts.
func TestForgetsASlowMoment(t *testing.T) {
	b := remote("x", 600)
	b.MayAdd = 0
	reports := []*pb.Report{cluster("a", reachAll, home("x", 2000, 3000, 0)), cluster("b", nil, b)}
	for _, step := range []struct {
		completed, want float64
		backlog         int64
	}{{545, 681, 20}, {681, 851, 20}, {851, 1064, 20}, {1000, 1000/1.1 - 500/60./1.1, 500}} {
		b.Completed, b.Backlog, b.Capacity = step.completed, step.backlog, max(b.Capacity, step.completed)
		if got := leaving(reports, nil); got[0].To != "b" || math.Abs(got[0].Rate-step.want) > 1 {
			t.Fatalf("%+v: %+v", step, got)
		}
	}
}

// Only the forecast is above what the home cluster can do: no work leaves, one cluster gets ready.
func TestForecastOnlyPrepares(t *testing.T) {
	a, b := home("x", 2000, 800, 0), remote("x", 0)
	b.Workers = 0
	reports := []*pb.Report{cluster("a", reachAll, a), cluster("b", nil, b)}
	expect := func(load float64) []Flow { return decide(reports, nil, map[source]float64{{"x", "a"}: load}) }
	if got := expect(900); len(got) != 0 { // 1000/1.1 is still possible
		t.Fatalf("%+v", got)
	}
	if got := expect(1200); len(got) != 1 || got[0].To != "b" || !got[0].Prepare || got[0].Rate != 0 {
		t.Fatalf("%+v", got)
	}
	a.MayAdd = 2 // the home cluster has space for more itself
	if got := expect(1200); len(got) != 0 {
		t.Fatalf("%+v", got)
	}
	a.MayAdd, a.Incoming = 0, 1500 // the load is there: work leaves, nothing more to prepare
	for _, f := range expect(2000) {
		if f.Prepare {
			t.Fatalf("%+v", f)
		}
	}
	b.Fits, a.Incoming = 0, 800
	if got := expect(1200); len(got) != 0 {
		t.Fatalf("%+v", got)
	}
}

// Workers that were never measured get a bit more than the slowest known worker would do. If they manage,
// they get more.
func TestUnmeasuredTarget(t *testing.T) {
	b := remote("x", 0)
	reports := []*pb.Report{cluster("a", reachAll, home("x", 2000, 2000, 0)), cluster("b", nil, b)}
	if got := leaving(reports, nil); len(got) != 1 || !near(got[0].Rate, 625) {
		t.Fatalf("%+v", got)
	}
	b.Completed = 600
	if got := leaving(reports, nil); !near(got[0].Rate, 750) {
		t.Fatalf("%+v", got)
	}
}

// A cluster without the application gets no work yet but learns that it is wanted there. One that runs it
// already is cheaper.
func TestNotInstalledYet(t *testing.T) {
	b, c := remote("x", 0), remote("x", 500)
	b.Workers, b.MayAdd = 0, 8
	a := cluster("a", reachAll, home("x", 2000, 1500, 0))
	got := leaving([]*pb.Report{a, cluster("b", nil, b)}, nil)
	if len(got) != 1 || got[0].To != "b" || got[0].Rate != 0 || !near(got[0].Wanted, 1500-1000/1.1) {
		t.Fatalf("%+v", got)
	}
	if got = leaving([]*pb.Report{a, cluster("b", nil, b), cluster("c", nil, c)}, nil); len(got) != 1 || got[0].To != "c" {
		t.Fatalf("%+v", got)
	}
	b.Fits = 0
	if got = leaving([]*pb.Report{a, cluster("b", nil, b)}, nil); len(got) != 1 || got[0].To != "" {
		t.Fatalf("%+v", got)
	}
}

func TestChoosesTheCheapestCluster(t *testing.T) {
	a := cluster("a", reachAll, home("x", 2000, 1500, 0))
	b, c := remote("x", 500), remote("x", 500)
	c.Workers, c.Capacity = 2, 1000 // no more workers needed there
	reports := []*pb.Report{a, cluster("b", nil, b), cluster("c", nil, c)}
	if got := leaving(reports, nil); len(got) != 1 || got[0].To != "c" {
		t.Fatalf("%+v", got)
	}
	// The same cost: stay with the cluster that has the work.
	c.Workers, c.Capacity = 1, 500
	for _, now := range []string{"b", "c"} {
		if got := leaving(reports, map[lane]bool{{"x", "a", now}: true}); len(got) != 1 || got[0].To != now {
			t.Fatalf("%s: %+v", now, got)
		}
	}
}

func TestSkipsClustersThatCannotHelp(t *testing.T) {
	a := home("x", 2000, 2000, 0)
	slow := remote("x", 2) // 5 messages take 2.5 s
	for name, reports := range map[string][]*pb.Report{
		"not reached":  {cluster("a", nil, a), cluster("b", nil, remote("x", 500))},
		"too far away": {cluster("a", map[string]float64{"b": 1900}, a), cluster("b", nil, remote("x", 500))},
		"too slow":     {cluster("a", reachAll, a), cluster("b", nil, slow)},
		"no address":   {cluster("a", reachAll, a), {Cluster: "b", Apps: []*pb.App{remote("x", 500)}}},
	} {
		if got := leaving(reports, nil); len(got) != 1 || got[0].To != "" || got[0].Rate != 0 {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

// Two clusters are needed, and what neither can take is reported.
func TestSplitsAndReportsTheRest(t *testing.T) {
	b, c := remote("x", 500), remote("x", 500)
	b.Fits, c.Fits = 1, 0
	got := leaving([]*pb.Report{cluster("a", reachAll, home("x", 2000, 3000, 0)), cluster("b", nil, b), cluster("c", nil, c)}, nil)
	sum := map[string]float64{}
	for _, f := range got {
		sum[f.To] += f.Wanted
	}
	if len(got) != 3 || !near(sum["b"], 1000/1.1) || !near(sum["c"], 500/1.1) || !near(sum["b"]+sum["c"]+sum[""], 3000-1000/1.1) {
		t.Fatalf("%+v", got)
	}
}

// Both applications could fill the space of b. The one with the shorter SLO comes first, and what b's own
// queue needs is not given away.
func TestSharesFreeSpace(t *testing.T) {
	x, y := remote("x", 500), remote("y", 500)
	x.Fits, y.Fits = 4, 4
	own := home("own", 5000, 1300, 2) // needs one more worker
	got := leaving([]*pb.Report{
		cluster("a", reachAll, home("x", 3000, 2100, 0), home("y", 1000, 2100, 0)),
		cluster("b", nil, x, y, own),
	}, nil)
	want := map[string]float64{}
	for _, f := range got {
		if f.To == "b" {
			want[f.App] += f.Wanted
		}
	}
	// 4 more workers fit: one for own, two for y (3 are enough for 1190/s), one for x.
	if !near(want["y"], 2100-1000/1.1) || !near(want["x"], 1000/1.1) {
		t.Fatalf("%+v", got)
	}
}

// A long-SLO workload drains its backlog over 90% of its SLO instead of a fixed 60 s window,
// so 10 queued 60 s jobs with a 15 min SLO stay on 1 home worker without overflowing.
func TestLongSLODrainDoesNotOverProvision(t *testing.T) {
	each := 1.0 / 60.0 // one 60 s GPU job per minute
	a := &pb.App{App: "gpu", SloMs: 15 * 60 * 1000, Incoming: 0, Completed: each, Capacity: each, Workers: 1, Batch: 1, Backlog: 10, Fits: 1, MayAdd: 0, Share: 0.5}
	b := &pb.App{App: "gpu", Remote: true, SloMs: 15 * 60 * 1000, Capacity: each, Workers: 1, Batch: 1, Fits: 4, MayAdd: 3, Share: 0.5}
	if got := leaving([]*pb.Report{cluster("a", reachAll, a), cluster("b", nil, b)}, nil); len(got) != 0 {
		t.Fatalf("expected 10 x 60s jobs to fit 15m SLO on 1 worker, got overflow: %+v", got)
	}
	// With 20 queued 60 s jobs, 20 / 810s = 0.0247/s > 0.0167/s, so excess overflows cleanly.
	a.Backlog = 20
	got := leaving([]*pb.Report{cluster("a", reachAll, a), cluster("b", nil, b)}, nil)
	want := (20.0/810.0 - each) / (1 + Margin)
	if len(got) != 1 || got[0].To != "b" || math.Abs(got[0].Wanted-want) > 1e-4 {
		t.Fatalf("expected overflow %.5f, got %+v", want, got)
	}
}
