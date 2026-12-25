package capacity

import (
	"math"
	"testing"
	"time"
)

func TestRateEstimatorFastWorkload(t *testing.T) {
	e := NewRateEstimator(0.1)
	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	// Tick 0: busy starts. Tick 1: first completion sets anchor. Ticks 2..4: 3 intervals.
	for i := range 5 {
		e.Observe(t0.Add(time.Duration(i)*time.Second), int64(i)*1000, true)
		if i < 4 {
			if _, ok := e.Rate(); ok {
				t.Fatalf("tick %d: confirmed too early", i)
			}
		}
	}
	rate, ok := e.Rate()
	if !ok || math.Abs(rate-1000) > 1e-9 {
		t.Fatalf("got rate=%v ok=%v, want 1000", rate, ok)
	}
}

func TestRateEstimatorSlowWorkload(t *testing.T) {
	e := NewRateEstimator(0.1)
	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	// Simulate a 10 s/job worker where the first in-flight job finishes after 3 s,
	// then subsequent jobs finish every 10 s with 0-ACK ticks in between.
	var acked int64
	for sec := 0; sec <= 33; sec++ {
		if sec == 3 || sec == 13 || sec == 23 || sec == 33 {
			acked++
		}
		e.Observe(t0.Add(time.Duration(sec)*time.Second), acked, true)
		if sec < 33 {
			if _, ok := e.Rate(); ok {
				t.Fatalf("sec %d: confirmed too early", sec)
			}
		}
	}
	rate, ok := e.Rate()
	if !ok || math.Abs(rate-0.1) > 1e-9 {
		t.Fatalf("got rate=%v ok=%v, want 0.1", rate, ok)
	}
}

func TestRateEstimatorNoisyWaitsUntilWithinMargin(t *testing.T) {
	e := NewRateEstimator(0.1)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var acked int64

	// Start busy and anchor on first completion.
	e.Observe(now, acked, true)
	now = now.Add(time.Second)
	acked++
	e.Observe(now, acked, true)

	// Alternating 7 s and 13 s jobs (mean 10 s, SD ~3 s, CV ~0.3).
	// Needs roughly (0.3 / 0.1)^2 = 9+ intervals before relative error < 0.10.
	durations := []int{7, 13, 7, 13, 7, 13, 7, 13, 7, 13, 7, 13}
	confirmedAt := -1
	for i, d := range durations {
		for s := 1; s < d; s++ {
			now = now.Add(time.Second)
			e.Observe(now, acked, true)
		}
		now = now.Add(time.Second)
		acked++
		e.Observe(now, acked, true)
		if _, ok := e.Rate(); ok && confirmedAt < 0 {
			confirmedAt = i + 1
		}
	}
	if confirmedAt <= minRateIntervals {
		t.Fatalf("confirmed too early at interval %d despite high variance", confirmedAt)
	}
	rate, ok := e.Rate()
	if !ok || math.Abs(rate-0.1) > 0.01 {
		t.Fatalf("got rate=%v ok=%v, want ~0.1", rate, ok)
	}
	if e.RelativeError() >= 0.1 {
		t.Fatalf("confirmed with error %v >= 0.1", e.RelativeError())
	}

	// Another 13 s job is within normal variation and must NOT trigger a slowdown reset.
	samplesBefore := e.Samples()
	for s := 1; s < 13; s++ {
		now = now.Add(time.Second)
		e.Observe(now, acked, true)
	}
	now = now.Add(time.Second)
	acked++
	e.Observe(now, acked, true)
	if e.Samples() != samplesBefore+1 {
		t.Fatalf("normal 13 s variation triggered false slowdown (samples %d -> %d)", samplesBefore, e.Samples())
	}
}

func TestRateEstimatorSlowdownDetection(t *testing.T) {
	e := NewRateEstimator(0.1)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var acked int64

	// Establish steady ~2400 msg/s.
	e.Observe(now, acked, true)
	for range 4 {
		now = now.Add(time.Second)
		acked += 2400
		e.Observe(now, acked, true)
	}
	if r, ok := e.Rate(); !ok || math.Abs(r-2400) > 1e-6 {
		t.Fatalf("baseline got %v %v", r, ok)
	}

	// Small 5% dip (within 10% margin) must not reset history.
	now = now.Add(time.Second)
	acked += 2280
	e.Observe(now, acked, true)
	if e.Samples() != 4 {
		t.Fatalf("5%% dip reset samples to %d", e.Samples())
	}

	// A single slow tick (e.g. quantization blip) must not trigger a slowdown.
	now = now.Add(time.Second)
	acked += 555
	e.Observe(now, acked, true)
	if r, _ := e.Rate(); r < 2000 {
		t.Fatalf("single slow tick caused premature drop to %v", r)
	}

	// Three consecutive slow ticks at 555 msg/s confirm the real slowdown.
	for range 2 {
		now = now.Add(time.Second)
		acked += 555
		e.Observe(now, acked, true)
	}
	r, ok := e.Rate()
	if !ok || math.Abs(r-555) > 1e-6 || e.Samples() != 3 {
		t.Fatalf("slowdown got rate=%v ok=%v samples=%d, want 555/true/3", r, ok, e.Samples())
	}

	// Speedup (e.g. after warmup) must reset stale slow samples once 3 fast intervals arrive.
	for i := range 3 {
		now = now.Add(time.Second)
		acked += 2400
		e.Observe(now, acked, true)
		if i < 2 {
			if r, _ := e.Rate(); math.Abs(r-555) > 1e-6 {
				t.Fatalf("speedup confirmed too early at interval %d: %v", i+1, r)
			}
		}
	}
	if r, ok := e.Rate(); !ok || math.Abs(r-2400) > 1e-6 {
		t.Fatalf("after speedup got rate=%v ok=%v, want 2400", r, ok)
	}
}

func TestRateEstimatorQuantizedMediumRate(t *testing.T) {
	e := NewRateEstimator(0.1)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var acked int64

	// ~2.2 msg/s polled every 1 s produces occasional dAck=1 and dAck=3 ticks.
	e.Observe(now, acked, true)
	now = now.Add(time.Second)
	acked += 2
	e.Observe(now, acked, true) // anchor

	ticks := []int64{2, 2, 2, 1, 3, 2, 2, 3, 2, 2, 1, 3, 2}
	for _, d := range ticks {
		now = now.Add(time.Second)
		acked += d
		e.Observe(now, acked, true)
	}
	r, ok := e.Rate()
	if !ok || math.Abs(r-2.08) > 0.15 {
		t.Fatalf("quantized ~2.1 msg/s got rate=%v ok=%v", r, ok)
	}
}

func TestRateEstimatorPauseAndReset(t *testing.T) {
	e := NewRateEstimator(0.1)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var acked int64

	// 2 intervals of 5 s/job.
	e.Observe(now, acked, true)
	now = now.Add(time.Second)
	acked++
	e.Observe(now, acked, true) // anchor
	for range 2 {
		now = now.Add(5 * time.Second)
		acked++
		e.Observe(now, acked, true)
	}

	// Idle pause of 60 s must not pollute the next interval.
	now = now.Add(time.Second)
	e.Observe(now, acked, false)
	now = now.Add(60 * time.Second)
	e.Observe(now, acked, true) // busy resumes
	now = now.Add(2 * time.Second)
	acked++
	e.Observe(now, acked, true) // re-anchor on first completion
	now = now.Add(5 * time.Second)
	acked++
	e.Observe(now, acked, true) // 3rd interval

	r, ok := e.Rate()
	if !ok || math.Abs(r-0.2) > 1e-9 {
		t.Fatalf("after pause got rate=%v ok=%v, want 0.2", r, ok)
	}

	// Counter reset clears everything.
	now = now.Add(time.Second)
	e.Observe(now, 0, true)
	if _, ok := e.Rate(); ok || e.Samples() != 0 {
		t.Fatalf("counter reset did not clear estimator")
	}
}
