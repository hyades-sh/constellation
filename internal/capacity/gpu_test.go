package capacity

import "testing"

func TestGPUForecast(t *testing.T) {
	a, err := MeasureGPU("A", 2, []float64{900, 900})
	if err != nil || a.CycleSeconds != 1 || a.ServiceSeconds != .9 {
		t.Fatal(a, err)
	}
	b := GPUProfile{"B", 1.9, 2}
	f, err := ForecastGPU([]GPUProfile{a, b}, 5)
	if err != nil || f.Seconds != 4 || f.Rate != 1.25 || f.Sustained != 1.5 || f.Jobs["A"] != 3 || f.Jobs["B"] != 2 {
		t.Fatal(f, err)
	}
	if _, err := ForecastGPU([]GPUProfile{a, a}, 5); err == nil {
		t.Fatal("shared device accepted")
	}
	if _, err := MeasureGPU("A", 1, []float64{1500}); err == nil {
		t.Fatal("overlapping sample accepted")
	}
}
