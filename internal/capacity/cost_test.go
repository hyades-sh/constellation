package capacity

import (
	"math"
	"testing"
)

func TestCostRLS(t *testing.T) {
	var m CostRLS
	if _, ok := m.Predict(); ok {
		t.Fatal("cold prediction")
	}
	if !m.Update(Cost{10, 2, 6}, 1) || !m.Update(Cost{40, 5, 9}, 1) {
		t.Fatal("update failed")
	}
	if m.Update(Cost{10, math.NaN(), 6}, 1) || m.Update(Cost{}, 1) {
		t.Fatal("bad sample accepted")
	}
	if v, _ := m.Predict(); v != (Cost{30, 4, 8}) {
		t.Fatal(v)
	}
}

func TestAdaptiveCost(t *testing.T) {
	for _, shift := range []float64{2, .5} {
		var a AdaptiveCost
		for _, x := range []float64{10, 10.1, 9.9, 10} {
			if change, ok := a.Observe(Cost{x, x / 2, 0}, 100, 2, 3); change || !ok {
				t.Fatal("stable window")
			}
		}
		old, _ := a.Predict()
		v := Cost{10 * shift, 5 * shift, 3 * shift}
		if change, ok := a.Observe(v, 100, 2, 3); !ok || !change {
			t.Fatal("missed shift")
		}
		if got, _ := a.Predict(); got != v || old == v {
			t.Fatal(old, got)
		}
		if _, ok := a.Observe(Cost{}, 0, 2, 3); ok {
			t.Fatal("invalid")
		}
		if got, _ := a.Predict(); got != v {
			t.Fatal("invalid update changed estimate")
		}
	}
}

func TestAdaptiveCostNoise(t *testing.T) {
	for _, v := range []Cost{{11, 5.5, 0}, {20, 5, 0}, {20, 2, 0}} {
		var a AdaptiveCost
		for range 4 {
			a.Observe(Cost{10, 5, 0}, 10, 2, 3)
		}
		if changed, _ := a.Observe(v, 10, 2, 3); changed {
			t.Fatal(v)
		}
	}
}
