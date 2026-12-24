package measure

import "testing"

const gi = int64(1) << 30

func node(name string, cpu, mem, gpu int64, reqCPU, reqMem int64) Node {
	return Node{Name: name, Ready: true, Schedulable: true, MaxPods: 110,
		Allocatable: Resources{MilliCPU: cpu, Memory: mem, GPU: gpu},
		Requested:   Resources{MilliCPU: reqCPU, Memory: reqMem}}
}

func TestFitsNodeByNode(t *testing.T) {
	// four nodes with half a core free each: a one-core pod fits on none of them
	s := Snapshot{Nodes: []Node{
		node("a", 1000, 8*gi, 0, 500, 0), node("b", 1000, 8*gi, 0, 500, 0),
		node("c", 1000, 8*gi, 0, 500, 0), node("d", 1000, 8*gi, 0, 500, 0),
	}}
	per, total, err := s.Fits(Resources{MilliCPU: 1000, Memory: gi})
	if err != nil || total != 0 {
		t.Fatalf("total = %d, err = %v; want 0 (2 cores free in sum, but no node has 1)", total, err)
	}
	if per["a"] != 0 {
		t.Fatalf("per node = %v", per)
	}
}

func TestFitsSmallestResourceLimits(t *testing.T) {
	s := Snapshot{Nodes: []Node{node("x", 8000, 4*gi, 0, 1000, gi)}} // free: 7 cores, 3 Gi
	_, total, _ := s.Fits(Resources{MilliCPU: 500, Memory: gi})
	if total != 3 { // CPU allows 14, memory 3
		t.Fatalf("total = %d, want 3 (memory limits)", total)
	}
}

func TestFitsSkipsUnusableNodes(t *testing.T) {
	notReady := node("nr", 8000, 8*gi, 0, 0, 0)
	notReady.Ready = false
	cordoned := node("co", 8000, 8*gi, 0, 0, 0)
	cordoned.Schedulable = false
	full := node("full", 8000, 8*gi, 0, 0, 0)
	full.Pods, full.MaxPods = 110, 110
	s := Snapshot{Nodes: []Node{notReady, cordoned, full, node("ok", 2000, 8*gi, 0, 0, 0)}}
	per, total, _ := s.Fits(Resources{MilliCPU: 1000})
	if total != 2 || per["ok"] != 2 || per["nr"] != 0 || per["co"] != 0 || per["full"] != 0 {
		t.Fatalf("per node = %v, total = %d", per, total)
	}
}

func TestFitsGPU(t *testing.T) {
	s := Snapshot{Nodes: []Node{node("g", 12000, 64*gi, 1, 0, 0), node("cpu", 12000, 64*gi, 0, 0, 0)}}
	per, total, _ := s.Fits(Resources{MilliCPU: 1000, Memory: gi, GPU: 1})
	if total != 1 || per["g"] != 1 || per["cpu"] != 0 {
		t.Fatalf("per node = %v, total = %d", per, total)
	}
}

func TestFitsRejectsEmptyRequest(t *testing.T) {
	if _, _, err := (Snapshot{}).Fits(Resources{}); err == nil {
		t.Fatal("want an error for a pod that requests nothing")
	}
}

func TestFreeNeverNegative(t *testing.T) {
	n := node("over", 1000, gi, 0, 1500, 2*gi) // overcommitted
	if f := n.Free(); f.MilliCPU != 0 || f.Memory != 0 {
		t.Fatalf("Free() = %+v, want zeros", f)
	}
}

func TestRoom(t *testing.T) {
	n := Node{Allocatable: Resources{MilliCPU: 2000, Memory: 1000}, Requested: Resources{MilliCPU: 500}, MaxPods: 10, Pods: 8}
	for _, tc := range []struct {
		req  Resources
		want int64
	}{{Resources{MilliCPU: 1000}, 1}, {Resources{MilliCPU: 100}, 2}, {Resources{GPU: 1}, 0}, {Resources{}, 2}} {
		if got := n.Room(tc.req); got != tc.want {
			t.Errorf("%+v: %d, want %d", tc.req, got, tc.want)
		}
	}
}
