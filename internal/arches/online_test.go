package arches

import (
	"github.com/hyades-sh/constellation/internal/capacity"
	"testing"
)

func TestOnlineColdStart(t *testing.T) {
	a, err := New(loadBundle(t), Capacity{}, Options{Policy: PolicyFixed})
	if err != nil {
		t.Fatal(err)
	}
	m := Metrics{ReadyPods: 2, DesiredPods: 2, BatchSize: 5, IncomingMsgS: 100, CompletedMsgS: 100}
	check := func(want int) {
		t.Helper()
		d, err := a.Decide(m)
		if err != nil || d.FloorPods != want || d.Pods != max(d.ProposedPods, want) {
			t.Fatalf("decision %+v, want floor %d, err %v", d, want, err)
		}
	}
	for range 4 {
		check(2)
	}
	if _, ok := a.EstimatedCapacity(5, 2); ok {
		t.Fatal("learned from demand-limited traffic")
	}
	m.Backlog = 10 // one batch in each worker's hands, nothing waits
	check(2)
	m.Backlog = 100
	check(3)
	m.DesiredPods = 3
	m.Backlog = 200
	check(3)
	m.DesiredPods = 2
	m.OldestAgeMS = 2000
	check(3)
}

func TestOnlineMeasurement(t *testing.T) {
	a, err := NewOnline(loadBundle(t), Options{})
	if err != nil {
		t.Fatal(err)
	}
	m := Metrics{ReadyPods: 2, DesiredPods: 3, BatchSize: 5, IncomingMsgS: 100, CompletedMsgS: 500, Saturated: true, Backlog: 10}
	for range 3 {
		a.onlineFloor(m, 1)
	}
	m.DesiredPods = 2
	for _, r := range []float64{200, 900} {
		m.CompletedMsgS = r
		a.onlineFloor(m, 1)
	}
	if _, ok := a.EstimatedCapacity(5, 2); ok {
		t.Fatal("learned too early")
	}
	m.CompletedMsgS = 205
	a.onlineFloor(m, 1)
	if v, ok := a.EstimatedCapacity(5, 2); !ok || v != 205 {
		t.Fatal(v, ok)
	}
	m.ReadyPods, m.DesiredPods = 4, 4
	if a.onlineFloor(m, 1) != 2 || a.onlineFloor(m, 0) != 4 {
		t.Fatal("wrong floor for partially measured table")
	}
}

func TestOnlineDropAndRecovery(t *testing.T) {
	a, err := NewOnline(loadBundle(t), Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		rate      float64
		saturated bool
		want      float64
	}{
		{100, true, 0}, {100, true, 0}, {100, true, 100},
		{10, false, 100}, {81, true, 100}, {80, true, 80},
		{100, true, 80}, {100, true, 100},
		{70, true, 70}, {30, true, 30}, {32, true, 30}, {31, true, 31},
	} {
		a.onlineFloor(Metrics{ReadyPods: 1, DesiredPods: 1, BatchSize: 5, Saturated: step.saturated, CompletedMsgS: step.rate}, 1)
		if got, _ := a.EstimatedCapacity(5, 1); got != step.want {
			t.Fatalf("step %+v got %v", step, got)
		}
	}
}

func TestOnlineWorkloadStep(t *testing.T) {
	a, err := NewOnline(loadBundle(t), Options{Policy: PolicyFixed})
	if err != nil {
		t.Fatal(err)
	}
	for _, rate := range []float64{2516.4, 2422.4, 2431.9, 2432.5, 2062, 555.3} {
		_, err = a.Decide(Metrics{ReadyPods: 1, DesiredPods: 1, BatchSize: 5, Saturated: true, CompletedMsgS: rate, IncomingMsgS: rate, Backlog: 9900})
		if err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := a.EstimatedCapacity(5, 1); got != 555.3 {
		t.Fatalf("first full heavy interval: got %v", got)
	}
}

func TestForecastFloor(t *testing.T) {
	a, err := NewOnline(loadBundle(t), Options{Policy: PolicyFixed})
	if err != nil {
		t.Fatal(err)
	}
	m := Metrics{ReadyPods: 1, DesiredPods: 1, BatchSize: 5, Saturated: true, CompletedMsgS: 100, IncomingMsgS: 290,
		Redis: &capacity.Window{Seconds: 5, CPUSeconds: .5, Quota: .5, Acked: 500}}
	for range 2 {
		a.onlineFloor(m, 1)
	}
	if got := a.onlineFloor(m, 1); got != 4 {
		t.Fatalf("forecast floor %d", got)
	}
	if _, ok := a.EstimatedCapacity(5, 4); ok {
		t.Fatal("forecast leaked into measurements")
	}
	if _, ok := a.ForecastCapacity(1, 4); ok {
		t.Fatal("mixed batches")
	}
	m.DesiredPods = 2
	if got := a.onlineFloor(m, 1); got != 2 {
		t.Fatal("stacked scale-up", got)
	}
	m.DesiredPods = 1
	m.Redis.Scope = "new-host"
	a.onlineFloor(m, 1)
	if _, ok := a.EstimatedCapacity(5, 1); ok {
		t.Fatal("retained previous host")
	}
	m.Saturated = false
	a.onlineFloor(m, 1)
	if _, ok := a.ForecastCapacity(5, 4); ok {
		t.Fatal("unsaturated forecast")
	}
}

func TestDecideUsesProfile(t *testing.T) {
	profiles := map[int]capacity.Profile{}
	for _, b := range BatchSizes {
		profiles[b] = capacity.Profile{ServiceMS: .1, Workers: []capacity.Worker{{CPUms: 9, DelayMS: 1, ReferenceMHz: 1000, Curve: []capacity.Point{{MHz: 1000}}}}}
	}
	a, err := NewOnline(loadBundle(t), Options{Policy: PolicyFixed, Profiles: profiles})
	if err != nil {
		t.Fatal(err)
	}
	d, err := a.Decide(Metrics{ReadyPods: 1, DesiredPods: 1, BatchSize: 5, IncomingMsgS: 290})
	if err != nil || d.FloorPods != 4 || d.Pods < 4 {
		t.Fatalf("profile not applied: %+v %v", d, err)
	}
}

func TestObserveCheckpoint(t *testing.T) {
	b := loadBundle(t)
	makeModel := func() *Arches {
		a, err := NewOnline(b, Options{Policy: PolicyFixed, FixedBatch: 5})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := makeModel()
	m := Metrics{ReadyPods: 1, DesiredPods: 1, BatchSize: 5, Saturated: true, CompletedMsgS: 50, Redis: &capacity.Window{Scope: "redis@node", Quota: 1, Seconds: 5, Acked: 250, CPUSeconds: 1}}
	for range 3 {
		d, err := a.Decide(m)
		if err != nil || d.BatchSize != 5 {
			t.Fatalf("%+v %v", d, err)
		}
	}
	c := a.Checkpoint()
	fresh := makeModel()
	if err := fresh.Restore(c); err != nil {
		t.Fatal(err)
	}
	c.Table[1][1] = 100
	m.Saturated = false
	if _, err := fresh.Decide(m); err != nil {
		t.Fatal(err)
	}
	if v, ok := fresh.EstimatedCapacity(5, 1); !ok || v != 50 {
		t.Fatalf("restored %v", v)
	}
	m.Redis.Scope = "other"
	if _, err := fresh.Decide(m); err != nil {
		t.Fatal(err)
	}
	if _, ok := fresh.EstimatedCapacity(5, 1); ok {
		t.Fatal("stale capacity")
	}
	if fresh.Restore(Checkpoint{}) == nil {
		t.Fatal("accepted empty checkpoint")
	}
}

func TestRequiredRate(t *testing.T) {
	a, err := NewOnline(loadBundle(t), Options{Policy: PolicyFixed})
	if err != nil {
		t.Fatal(err)
	}
	if v := a.RequiredRate(Metrics{IncomingMsgS: 1000, Backlog: 6000}); v < 1199.999 || v > 1200.001 {
		t.Fatal(v)
	}
}

func TestOnlineFloorIgnoresNegligibleGrowth(t *testing.T) {
	floor := func(m Metrics, before float64) int {
		t.Helper()
		a, err := NewOnline(loadBundle(t), Options{Policy: PolicyFixed, FixedBatch: 5})
		if err != nil {
			t.Fatal(err)
		}
		m.DesiredPods, m.BatchSize = m.ReadyPods, 5
		first := m
		first.Backlog = before
		if _, err := a.Decide(first); err != nil {
			t.Fatal(err)
		}
		d, err := a.Decide(m)
		if err != nil {
			t.Fatal(err)
		}
		return d.FloorPods
	}
	for _, tc := range []struct {
		name   string
		m      Metrics
		before float64
		want   int
	}{
		{"2 to 3 messages at 200 msg/s", Metrics{IncomingMsgS: 200, CompletedMsgS: 200, Backlog: 3, ReadyPods: 2}, 2, 2},
		{"60 messages at 3000 msg/s are 20 ms", Metrics{IncomingMsgS: 3000, CompletedMsgS: 3000, Backlog: 60, ReadyPods: 4}, 40, 4},
		{"one worker falls behind", Metrics{IncomingMsgS: 500, CompletedMsgS: 300, Backlog: 1000, ReadyPods: 1}, 100, 2},
		{"slow jobs: 9 waiting at 1 msg/s", Metrics{IncomingMsgS: 1, CompletedMsgS: 1, Backlog: 14, ReadyPods: 1}, 13, 2},
		{"nothing completes", Metrics{IncomingMsgS: 10, Backlog: 60, ReadyPods: 1}, 10, 2},
	} {
		if got := floor(tc.m, tc.before); got != tc.want {
			t.Errorf("%s: floor %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestWaiting(t *testing.T) {
	a, err := NewOnline(loadBundle(t), Options{Policy: PolicyFixed}) // SLO 2 s, margin 10%
	if err != nil {
		t.Fatal(err)
	}
	m := Metrics{CompletedMsgS: 1000, ReadyPods: 2, BatchSize: 5}
	for backlog, want := range map[float64]bool{0: false, 10: false, 209: false, 210: true, 5000: true} {
		m.Backlog = backlog
		if a.Waiting(m) != want {
			t.Errorf("backlog %v: %v", backlog, !want)
		}
	}
}

func TestOnlineIntervalCapacity(t *testing.T) {
	a, err := NewOnline(loadBundle(t), Options{Policy: PolicyFixed, FixedBatch: 5})
	if err != nil {
		t.Fatal(err)
	}
	unknown := 0.0
	m := Metrics{ReadyPods: 1, DesiredPods: 1, BatchSize: 5, Saturated: true, IncomingMsgS: 0.1, CompletedMsgS: 0.2, CapacityMsgS: &unknown}
	for range 4 {
		a.onlineFloor(m, 1)
	}
	if _, ok := a.EstimatedCapacity(5, 1); ok {
		t.Fatal("learned from 5 s CompletedMsgS while interval capacity was unknown")
	}

	confirmed := 0.1
	m.CapacityMsgS = &confirmed
	a.onlineFloor(m, 1)
	if v, ok := a.EstimatedCapacity(5, 1); !ok || v != 0.1 {
		t.Fatalf("got %v %v, want 0.1", v, ok)
	}

	// Simulate confirmed second cell, then a slowdown on cell 1 clears cell 2.
	c2 := 0.2
	a.onlineFloor(Metrics{ReadyPods: 2, DesiredPods: 2, BatchSize: 5, Saturated: true, CompletedMsgS: 0.2, CapacityMsgS: &c2}, 1)
	slower := 0.05
	m.CapacityMsgS = &slower
	a.onlineFloor(m, 1)
	if v, ok := a.EstimatedCapacity(5, 1); !ok || v != 0.05 {
		t.Fatalf("slowdown cell 1: got %v %v, want 0.05", v, ok)
	}
	if _, ok := a.EstimatedCapacity(5, 2); ok {
		t.Fatal("slowdown did not invalidate other pod count cell")
	}
}

func TestOnlineArbitraryMaxPodsAndBatchSize(t *testing.T) {
	b := loadBundle(t)
	a, err := NewOnline(b, Options{Policy: PolicyFixed, FixedBatch: 4, MaxPods: 16})
	if err != nil {
		t.Fatal(err)
	}

	// Learn capacities above the legacy 8-pod pretrained limit with a non-legacy batchSize (4).
	for pods := 8; pods <= 12; pods++ {
		capRate := float64(pods) * 100.0
		d, err := a.Decide(Metrics{
			ReadyPods:     pods,
			DesiredPods:   pods,
			BatchSize:     4,
			Saturated:     true,
			IncomingMsgS:  1400, // needs > 1540/s with 10% margin
			CompletedMsgS: capRate,
			CapacityMsgS:  &capRate,
			Backlog:       50,
		})
		if err != nil {
			t.Fatalf("pods=%d: %v", pods, err)
		}
		if d.BatchSize != 4 {
			t.Fatalf("pods=%d: batch = %d, want 4", pods, d.BatchSize)
		}
		if d.Pods != pods+1 {
			t.Fatalf("pods=%d: got %d pods, want %d (must scale beyond 8)", pods, d.Pods, pods+1)
		}
		if got, ok := a.EstimatedCapacity(4, pods); !ok || got != capRate {
			t.Fatalf("EstimatedCapacity(4, %d) = %v (%v), want %v", pods, got, ok, capRate)
		}
	}

	// Checkpoint and restore must preserve arbitrary batchSize and >8 pod capacities.
	cp := a.Checkpoint()
	restored, err := NewOnline(b, Options{Policy: PolicyFixed, FixedBatch: 4, MaxPods: 16})
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Restore(cp); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if got, ok := restored.EstimatedCapacity(4, 12); !ok || got != 1200 {
		t.Fatalf("restored EstimatedCapacity(4, 12) = %v (%v), want 1200", got, ok)
	}

	// When traffic drops, scales cleanly back down from 12 pods to 9 (10*100 >= 950*1.1=1045 -> 11).
	d, err := restored.Decide(Metrics{
		ReadyPods:     12,
		DesiredPods:   12,
		BatchSize:     4,
		IncomingMsgS:  950,
		CompletedMsgS: 950,
		Backlog:       0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if d.Pods != 11 {
		t.Fatalf("scale down from 12: got %d pods, want 11", d.Pods)
	}
}
