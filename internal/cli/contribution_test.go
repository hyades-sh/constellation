package cli

import (
	"strings"
	"testing"
	"time"
)

func TestContribution(t *testing.T) {
	for _, tc := range []struct{ from, to, change, want string }{
		{"a", "a,b@node/uid", "", "added b@node batch=5 before=100.0 after=90.0 estimated_contribution=-10.0"},
		{"a,b@node/uid", "a", "", "removed b@node batch=5 before=100.0 after=90.0 estimated_contribution=+10.0"},
		{"a", "a,b,c", "", ""},
		{"a/0", "a/1,b", "", ""},
		{"a", "a,b", "empty", ""},
		{"a", "a,b", "batch", ""},
	} {
		var tr contributionTracker
		var a reading
		a.Stable = true
		a.Identity = tc.from
		a.lag = 1
		a.batch = 5
		a.at = time.Now()
		for _, v := range []float64{100, 900, 95} {
			tr.record(a, true, v)
		}
		b := a
		b.Identity = tc.to
		if tc.change == "empty" {
			b.lag = 0
		}
		if tc.change == "batch" {
			b.batch = 10
		}
		tr.checkContinuity([]reading{a, b})
		b.lag = 1
		for _, v := range []float64{80, 90} {
			if tr.record(b, true, v) != "" {
				t.Fatal("premature estimate")
			}
		}
		got := tr.record(b, true, 100)
		if (tc.want == "" && got != "") || !strings.HasPrefix(got, tc.want) {
			t.Errorf("%+v got %q", tc, got)
		}
	}
}
