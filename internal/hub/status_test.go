package hub

import (
	"context"
	"testing"
	"time"

	pb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
)

func TestStatus(t *testing.T) {
	s := NewServer(time.Minute)
	s.started = time.Time{}
	a := cluster("a", reachAll, home("x", 2000, 2000, 0))
	a.Nodes, a.Cpu, a.CpuFree = 2, 16, 3.5
	for _, r := range []*pb.Report{cluster("b", nil, remote("x", 500)), a} {
		if _, err := s.Exchange(context.Background(), r); err != nil {
			t.Fatal(err)
		}
	}
	got := s.Status(time.Now())
	if len(got.Clusters) != 2 || got.Clusters[0].Name != "a" || got.Clusters[0].CPU != [2]float64{3.5, 16} || got.Clusters[0].Silent {
		t.Fatalf("%+v", got.Clusters)
	}
	if len(got.Apps) != 1 || got.Apps[0].Home != "a" || len(got.Apps[0].Places) != 2 {
		t.Fatalf("%+v", got.Apps)
	}
	if away := got.Apps[0].Places[1]; away.Cluster != "b" || away.Sent <= 0 {
		t.Fatalf("%+v", away)
	}
	if later := s.Status(time.Now().Add(4 * time.Minute)); !later.Clusters[0].Silent {
		t.Fatal("a cluster that no longer reports counts as connected")
	}
}
