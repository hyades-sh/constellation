package cli

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Compare adjacent saturated plateaus. This estimate never feeds the controller.
type contributionTracker struct {
	identity string
	rates    []float64
	baseline string
	before   float64
	expiry   time.Time
}

// Preserve the baseline across scaling only, never across a traffic gap or reset.
func (t *contributionTracker) checkContinuity(samples []reading) {
	prev := samples[0]
	for _, s := range samples {
		if s.lag <= 0 || s.batch != prev.batch || s.acked < prev.acked || s.added < prev.added || s.at.Sub(prev.at) > 2*time.Second || (!t.expiry.IsZero() && s.at.After(t.expiry)) {
			*t = contributionTracker{}
			return
		}
		if t.identity != "" && (!s.Stable || s.Identity != t.identity) {
			if len(t.rates) == 3 {
				t.baseline = t.identity
				t.before = t.median()
				t.expiry = s.at.Add(time.Minute)
			} else {
				t.baseline = ""
			}
			t.identity = ""
			t.rates = nil
		}
		prev = s
	}
}

func (t *contributionTracker) median() float64 {
	v := slices.Clone(t.rates)
	slices.Sort(v)
	return v[1]
}

func (t *contributionTracker) record(s reading, saturated bool, rate float64) string {
	if !saturated || rate <= 0 {
		*t = contributionTracker{}
		return ""
	}
	t.identity = s.Identity
	t.rates = append(t.rates, rate)
	if len(t.rates) > 3 {
		t.rates = t.rates[1:]
	}
	if len(t.rates) < 3 || t.baseline == "" {
		return ""
	}
	old, newPods := strings.Split(t.baseline, ","), strings.Split(t.identity, ",")
	t.baseline = ""
	t.expiry = time.Time{}
	after := t.median()
	delta := after - t.before
	action := "added"
	if len(old) > len(newPods) {
		old, newPods = newPods, old
		delta = -delta
		action = "removed"
	}
	if len(newPods) != len(old)+1 {
		return ""
	}
	for _, id := range old {
		if !slices.Contains(newPods, id) {
			return ""
		}
	}
	for _, id := range newPods {
		if !slices.Contains(old, id) {
			pod, _, _ := strings.Cut(id, "/")
			return fmt.Sprintf("%s %s batch=%d before=%.1f after=%.1f estimated_contribution=%+.1f msg/s", action, pod, s.batch, t.before, after, delta)
		}
	}
	return ""
}
