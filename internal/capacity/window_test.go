package capacity

import "testing"

func TestCountWindow(t *testing.T) {
	var w CountWindow
	if w.Estimate(10) != nil {
		t.Fatal("cold prediction")
	}
	for _, n := range []int64{12, 6, 0, 4} {
		w.Add(CostSlice{n, 1000, 500, 200}, 3)
	}
	v := w.Estimate(10)
	if v.ACK != 10 || v.Seconds != 3 || !v.Reached || v.Cost != (Cost{300, 150, 60}) {
		t.Fatal(v)
	}
	w.Add(CostSlice{2, 1000, 500, 200}, 3)
	v = w.Estimate(10)
	if v.ACK != 6 || v.Reached || v.CycleMS != 500 {
		t.Fatal(v)
	}
	w.Add(CostSlice{500, 1000, 500, 0}, 3)
	if v = w.Estimate(10); v.ACK != 500 || v.Seconds != 1 || v.CycleMS != 2 {
		t.Fatal(v)
	}
	for range 3 {
		w.Add(CostSlice{0, 1000, 0, 0}, 3)
	}
	if w.Estimate(10) != nil {
		t.Fatal("stale forecast")
	}
}
