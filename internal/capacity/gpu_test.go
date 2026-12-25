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

func TestGPUFleetLearnAndForecast(t *testing.T) {
	var f GPUFleet

	// Homogeneous placement: 2 identical Xaviers doing 4.0 msg/s -> 2.0 each.
	if !f.Observe([]string{"Xavier@1377MHz", "Xavier@1377MHz"}, 4.0) {
		t.Fatal("failed to learn homogeneous GPU model")
	}
	if f.Rates["Xavier@1377MHz"] != 2.0 {
		t.Fatalf("Xavier rate = %v, want 2.0", f.Rates["Xavier@1377MHz"])
	}

	// Two unseen models at once cannot be separated.
	if f.Observe([]string{"Nano@921MHz", "Orin@1300MHz"}, 5.0) {
		t.Fatal("should not guess when two GPU models are unknown")
	}

	// Incremental addition: 1 Xavier (known 2.0) + 1 Nano -> Nano = 0.5.
	if !f.Observe([]string{"Xavier@1377MHz", "Nano@921MHz"}, 2.5) {
		t.Fatal("failed to learn incremental GPU model")
	}
	if f.Rates["Nano@921MHz"] != 0.5 {
		t.Fatalf("Nano rate = %v, want 0.5", f.Rates["Nano@921MHz"])
	}

	// An inferred model can be refined if totalRate improves (e.g. after warmup).
	if !f.Observe([]string{"Xavier@1377MHz", "Nano@921MHz"}, 2.8) {
		t.Fatal("failed to refine inferred GPU model")
	}
	if f.Rates["Nano@921MHz"] < 0.799 || f.Rates["Nano@921MHz"] > 0.801 {
		t.Fatalf("refined Nano rate = %v, want 0.8", f.Rates["Nano@921MHz"])
	}
	// Restore 0.5 for the forecast check below.
	f.Observe([]string{"Xavier@1377MHz", "Nano@921MHz"}, 2.5)

	// Forecast unseen combination: 2 Nanos + 1 Xavier = 3.0 msg/s.
	got, err := f.Forecast([]string{"Nano@921MHz", "Nano@921MHz", "Xavier@1377MHz"})
	if err != nil || got != 3.0 {
		t.Fatalf("forecast got %v err %v, want 3.0", got, err)
	}

	// Unknown model in candidate placement returns an error.
	if _, err := f.Forecast([]string{"Xavier@1377MHz", "Orin@1300MHz"}); err == nil {
		t.Fatal("forecast accepted unmeasured GPU model")
	}
}
