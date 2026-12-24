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
