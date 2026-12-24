package capacity

import (
	"math"
	"testing"
)

func TestGroupCounter(t *testing.T) {
	lag := int64(10)
	g := GroupCounter{Added: 100, Pending: 5, Lag: &lag}
	if n, ok := g.Completed(); !ok || n != 85 {
		t.Fatal(n)
	}
	g.Lag = nil
	if _, ok := g.Completed(); ok {
		t.Fatal("unknown lag")
	}
}
func TestShares(t *testing.T) {
	pods := map[string]PodWork{"a": {5, 2, 1000}, "b": {10, 4, 2000}}
	r, ok := Shares(300, pods)
	if !ok || r["a"] != 100 || r["b"] != 200 {
		t.Fatal(r)
	}
	pods["a"] = PodWork{5, 2, math.NaN()}
	if _, ok := Shares(300, pods); ok {
		t.Fatal("invalid MHz")
	}
}
