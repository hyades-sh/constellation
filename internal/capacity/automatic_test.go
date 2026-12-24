package capacity

import (
	"math"
	"testing"
)

func TestFitCurvePooling(t *testing.T) {
	points := []Point{{90, 2000}, {50, 1400}, {30, 1600}, {50, 1200}, {10, 800}}
	got, err := FitCurve(points)
	if err != nil || len(got) != 4 || got[1].MHz != 1400 || got[2].MHz != 1400 || got[0].BusyPct != 10 || points[0].BusyPct != 90 {
		t.Fatal(got, err)
	}
	for _, bad := range [][]Point{nil, {{-1, 200}}, {{10, math.NaN()}}, {{101, 300}}} {
		if _, err := FitCurve(bad); err == nil {
			t.Fatal(bad)
		}
	}
}

func TestTransferReference(t *testing.T) {
	r := Reference{Seconds: 5, CPUSeconds: 3, MHz: 2000, RedisSeconds: .5, Acked: 10000, Calls: 14000}
	src := Node{Curve: []Point{{0, 2000}}, PingMS: .2}
	dst := Node{Curve: []Point{{0, 1000}}, PingMS: 1.2}
	for _, tc := range []struct {
		node Node
		want float64
	}{{src, 2000}, {dst, 1000 / 2.2}} {
		p, err := r.Transfer(src, tc.node)
		if err != nil {
			t.Fatal(err)
		}
		rates, err := p.Rates(1)
		if err != nil || math.Abs(rates[1]-tc.want) > 1e-8 {
			t.Fatal(rates, err)
		}
	}
	if _, err := r.Transfer(dst, src); err == nil {
		t.Fatal("negative inferred wait")
	}
	r.Acked = 0
	if _, err := r.Transfer(src, dst); err == nil {
		t.Fatal("empty reference")
	}
}
