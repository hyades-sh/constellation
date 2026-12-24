package capacity

import (
	"math"
	"strings"
	"testing"
)

// Redis is on r. Host b is remote: its messages wait longer.
func candidateHistory() Components {
	var c Components
	fit := PlacementProfile{RedisNode: "r", ServiceMS: .1, Workers: map[string]Worker{
		"r": {ReferenceMHz: 2000, DelayMS: .2}, "b": {ReferenceMHz: 2000, DelayMS: 2}}}
	c.Observe(Fleet{Placement: "r,b", Acked: 1000, Cycles: 600000, ServiceMS: .1}, "r", &fit)
	return c
}

func TestForecastSamePodCountDifferentPlacement(t *testing.T) {
	c := candidateHistory()
	rate := func(nodes ...string) float64 {
		t.Helper()
		f, err := c.Forecast(nodes, "r", 1)
		if err != nil {
			t.Fatal(err)
		}
		return f.Rate
	}
	if near, far := rate("r", "r", "b"), rate("r", "b", "b"); near <= far {
		t.Fatalf("three workers: %v next to Redis, %v remote", near, far)
	}
	if two, three := rate("r", "b"), rate("r", "b", "b"); three <= two {
		t.Fatalf("a repeated host was dropped: %v, %v", two, three)
	}
	// 0.1 ms of Redis CPU per message at 0.2 cores is at most 2000 msg/s.
	f, err := c.Forecast([]string{"r", "r", "r", "b"}, "r", .2)
	if err != nil || math.Abs(f.Rate-2000) > 1e-9 {
		t.Fatal(f, err)
	}
}

func TestForecastSourceAndUnknown(t *testing.T) {
	c := candidateHistory()
	for _, tc := range []struct {
		nodes []string
		want  string
	}{
		{[]string{"r", "b"}, "mixed history"},
		{[]string{"b"}, "fallback: mixed history for a remote placement, pooled CPU cost"},
	} {
		if f, err := c.Forecast(tc.nodes, "r", 1); err != nil || f.Source != tc.want || f.Fallback != strings.HasPrefix(tc.want, "fallback") {
			t.Fatal(f, err)
		}
	}
	if f, err := c.Forecast([]string{"r", "new"}, "r", 1); err == nil || f.Rate != 0 {
		t.Fatal("invented a rate for a node without history", f)
	}
	if _, err := (Components{}).Forecast([]string{"r"}, "r", 1); err == nil {
		t.Fatal("accepted empty history")
	}
	if _, err := c.Forecast([]string{"r"}, "r", 0); err == nil {
		t.Fatal("accepted an unknown Redis budget")
	}
}
