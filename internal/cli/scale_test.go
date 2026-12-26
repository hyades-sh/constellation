package cli

import (
	"testing"
	"time"

	"github.com/kemalcanbora/constellation/internal/kube"
)

func TestAllowedWorkers(t *testing.T) {
	now := time.Unix(1000, 0)
	a := scaler{}
	fit := kube.WorkerFit{Hosts: []kube.HostFit{{Node: "a", Room: 1}, {Node: "b", Room: 1}, {Node: "c", Reason: "node is cordoned"}}}
	for _, tc := range []struct{ current, n, want int }{{1, 2, 2}, {1, 8, 3}, {4, 2, 2}, {3, 3, 3}} {
		if got := a.allowed(now, tc.current, tc.n, fit); got != tc.want {
			t.Errorf("%d to %d: %d, want %d", tc.current, tc.n, got, tc.want)
		}
	}
	if got := a.allowed(now, 1, 5, kube.WorkerFit{}); got != 5 {
		t.Error("room unknown must not block scaling:", got)
	}
	a.noAddsUntil = now.Add(time.Minute)
	if up, down := a.allowed(now, 2, 5, fit), a.allowed(now, 2, 1, fit); up != 2 || down != 1 {
		t.Error("after a failed scale-up:", up, down)
	}
}

func TestParseStartLimit(t *testing.T) {
	if d, err := parseStartLimit(""); err != nil || d != defaultStartLimit {
		t.Fatalf("empty: %v, %v", d, err)
	}
	if d, err := parseStartLimit("10m"); err != nil || d != 10*time.Minute {
		t.Fatalf("10m: %v, %v", d, err)
	}
	for _, bad := range []string{"0s", "-5s", "nope"} {
		if _, err := parseStartLimit(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestDrainWindow(t *testing.T) {
	for _, tc := range []struct {
		slo  time.Duration
		want float64
	}{
		{2 * time.Second, 60},
		{60 * time.Second, 60},
		{5 * time.Minute, 270},
		{15 * time.Minute, 810},
	} {
		if got := drainWindow(tc.slo); got != tc.want {
			t.Errorf("drainWindow(%s) = %v, want %v", tc.slo, got, tc.want)
		}
	}
}

func TestStartLimitDefaultsAndPropagation(t *testing.T) {
	if got := (&scaler{}).limit(); got != defaultStartLimit {
		t.Fatalf("scaler default: %v", got)
	}
	if got := (&scaler{startLimit: 8 * time.Minute}).limit(); got != 8*time.Minute {
		t.Fatalf("scaler custom: %v", got)
	}
	if got := (&installer{}).limit(); got != defaultStartLimit {
		t.Fatalf("installer default: %v", got)
	}
	if got := (&installer{startLimit: 8 * time.Minute}).limit(); got != 8*time.Minute {
		t.Fatalf("installer custom: %v", got)
	}
	if got := (&hubLink{}).staleLimit(); got != defaultStaleAfter {
		t.Fatalf("hubLink default: %v", got)
	}
	if got := (&hubLink{staleAfter: 9 * time.Minute}).staleLimit(); got != 9*time.Minute {
		t.Fatalf("hubLink custom: %v", got)
	}
}
