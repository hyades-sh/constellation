package cli

import (
	"github.com/kemalcanbora/constellation/internal/arches"
	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/nodecollector"
	"io"
	"math"
	"testing"
)

func TestMeasuredCurve(t *testing.T) {
	report := nodecollector.Report{Busy: map[string]*nodecollector.Stats{"cpu": {Count: 1, Mean: 25}},
		Policies: map[string]*nodecollector.Policy{"policy0": {Governor: "schedutil", Frequency: nodecollector.Stats{Count: 10, Mean: 1500}}}}
	got, err := curve(report, nil)
	if err != nil || len(got) != 1 || got[0].MHz != 1500 {
		t.Fatal(got, err)
	}
	first := `{"WorkMS":1,"WaitMS":2,"Pass":1,"Policy":"policy0","Governor":"schedutil","BusyPct":32,"MHz":{"samples":10,"mean":1100}}`
	second := `{"WorkMS":1,"WaitMS":2,"Pass":2,"Policy":"policy0","Governor":"schedutil","BusyPct":34,"MHz":{"samples":10,"mean":1300}}`
	if _, err := curve(report, []byte(first)); err == nil {
		t.Fatal("unpaired sweep")
	}
	got, err = curve(report, []byte(first+"\n"+second))
	if err != nil || len(got) != 1 || got[0].MHz != 1200 || got[0].BusyPct != 33 {
		t.Fatal(got, err)
	}
}

func TestAutoProfilePlacement(t *testing.T) {
	b, err := arches.LoadBundle("../../bundles/seed1/bundle.json")
	if err != nil {
		t.Fatal(err)
	}
	a, err := arches.NewOnline(b, arches.Options{})
	if err != nil {
		t.Fatal(err)
	}
	nodes := map[string]capacity.Node{
		"a": {Curve: []capacity.Point{{MHz: 2000}}, PingMS: .2},
		"b": {Curve: []capacity.Point{{MHz: 1000}}, PingMS: 1.2},
	}
	ref := capacity.Reference{Seconds: 5, CPUSeconds: 3, MHz: 2000, RedisSeconds: .5, Acked: 10000, Calls: 14000}
	batch, err := profileNodes(io.Discard, nodes, "a", 5, ref)
	if err != nil {
		t.Fatal(err)
	}
	profiles := map[int]map[string]capacity.Profile{5: batch}
	for _, tc := range []struct {
		placement string
		want      float64
	}{{"a", 2000}, {"b,b", 1000 / 2.2}, {"a,b", 0}, {"unknown", 0}} {
		if err := install(a, profiles, tc.placement); err != nil {
			t.Fatal(err)
		}
		rate, ok := a.ForecastCapacity(5, 1)
		if ok != (tc.want > 0) || math.Abs(rate-tc.want) > 1e-7 {
			t.Fatal(tc, rate, ok)
		}
		if _, ok := a.ForecastCapacity(20, 1); ok {
			t.Fatal("unobserved batch")
		}
	}
}
