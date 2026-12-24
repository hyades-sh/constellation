package capacity

import (
	"math"
	"testing"
)

// Frozen outputs of an independent Python implementation.
func TestMixedPlacementParity(t *testing.T) {
	for _, tc := range []struct {
		cpu  float64
		want [4]float64
	}{
		{0.31401511253057346, [4]float64{2530.5587819982643, 4577.935688217867, 4938.426285571123, 2905.7926025285965}},
		{1.7145818295475195, [4]float64{796.6006005692047, 1330.8486928763518, 1590.1256309917394, 1056.569536307847}},
	} {
		delay := 1000/2451.7 - 0.31401511253057346
		p := Profile{ServiceMS: 0.06890741910397648, Workers: []Worker{
			{tc.cpu, 2201, delay + 1.2*(.158-.111), []Point{{0, 2201.6}}},
			{tc.cpu, 2201, delay + 1.2*(1.702-.111), []Point{{32.651, 1180.1}, {49.237, 2147.55}, {49.821, 2147.55}, {49.876, 2147.55}, {65.887, 2201.2125}, {74.267, 2201.2125}, {79.401, 2201.2125}, {88.456, 2201.2125}}},
		}}
		for i, order := range [][]int{{0, 1}, {0, 1, 0}, {0, 1, 0, 1}, {0, 1, 1}} {
			p.Order = order
			got, err := p.Rates(len(order))
			if err != nil || math.Abs(got[len(order)]-tc.want[i]) > 1e-7 {
				t.Fatalf("%v: %v %v", order, got, err)
			}
		}
	}
}
func TestDemand(t *testing.T) {
	var d Demand
	if _, ok := d.Cost(1); ok {
		t.Fatal("cold estimate")
	}
	w := Window{Seconds: 5, CPUSeconds: 2.5, Acked: 50000, Quota: .5}
	if !d.Observe(4, w) {
		t.Fatal("rejected valid window")
	}
	if _, _, ok := d.Fit(); ok {
		t.Fatal("fit from one stage")
	}
	w.Acked = 62500
	d.Observe(8, w)
	a, b, ok := d.Fit()
	if !ok || a != 30 || b != 80 {
		t.Fatal(a, b)
	}
	if got, _ := d.Predict(16, 20000); math.Abs(got-500000./35) > 1e-6 {
		t.Fatal(got)
	}
	if got, _ := d.Predict(16, 9000); got != 9000 {
		t.Fatal(got)
	}
	w.Quota = 1
	d.Observe(8, w)
	if _, _, ok := d.Fit(); ok {
		t.Fatal("mixed quotas")
	}
	w.Acked = 0
	if d.Observe(8, w) {
		t.Fatal("empty window")
	}
}
func TestInvalidProfile(t *testing.T) {
	p := Profile{ServiceMS: .1, Workers: []Worker{{1, 1000, .2, []Point{{0, 2000}, {50, 1000}}}}}
	if _, err := p.Rates(4); err == nil {
		t.Fatal("accepted decreasing curve")
	}
}

// Replay the four- and eight-pod stages that precede each held-out 16-pod window.
// Values are aggregated from the raw windows with the last sample kept separate.
func TestPythonDemandReplay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		windows []Window
		want    float64
	}{
		{"redis_transition_run", []Window{
			{Seconds: 20.008735946379602, CPUSeconds: 10.003553, Acked: 144385, Quota: .5},
			{Seconds: 15.008382025174797, CPUSeconds: 7.5046620000000015, Acked: 133072, Quota: .5},
			{Seconds: 5.002697559073567, CPUSeconds: 2.501390999999998, Acked: 44519, Quota: .5},
		}, 10053.350461585324},
		{"orders_transfer", []Window{
			{Seconds: 20.009707734920084, CPUSeconds: 10.007979, Acked: 197558, Quota: .5},
			{Seconds: 15.008702741004527, CPUSeconds: 7.506095999999999, Acked: 183503, Quota: .5},
			{Seconds: 5.002673827111721, CPUSeconds: 2.5021430000000002, Acked: 61476, Quota: .5},
		}, 13959.880535068316},
		{"redis_pressure_half_live", []Window{
			{Seconds: 20.010342319495976, CPUSeconds: 10.003867999999999, Acked: 143648, Quota: .5},
			{Seconds: 15.008186060003936, CPUSeconds: 7.502825999999997, Acked: 132967, Quota: .5},
			{Seconds: 5.002763779833913, CPUSeconds: 2.499793000000004, Acked: 44281, Quota: .5},
		}, 10030.838216635138},
	} {
		var d Demand
		for i, n := range []int{4, 8, 8} {
			if !d.Observe(n, tc.windows[i]) {
				t.Fatal(tc.name)
			}
		}
		got, ok := d.Predict(16, 14142.274101522311)
		if !ok || math.Abs(got-tc.want) > 1e-7 {
			t.Fatalf("%s: got %.9f want %.9f", tc.name, got, tc.want)
		}
	}
}
