package capacity

import "math"

// Window is for an isolated Redis main thread. Quota is in CPU cores.
type Window struct {
	Seconds, CPUSeconds, Quota float64
	Acked                      int64
	// Scope identifies the Redis process and placement regime.
	Scope string
}

type stage struct {
	cpu   float64
	acked int64
}

// Demand belongs to one app, batch, placement regime and Redis instance.
type Demand struct {
	stages              map[int]stage
	pods                int
	scope               string
	cores, lastUS, rate float64
}

// Observe consumes a complete saturated interval. Revisited pod counts
// replace the previous stage. Adjacent windows are weighted by ACK count.
func (d *Demand) Observe(pods int, w Window) bool {
	if pods < 1 || !positive(w.Seconds) || !positive(w.CPUSeconds) || w.CPUSeconds > w.Seconds*1.01 || w.Acked <= 0 || !positive(w.Quota) {
		return false
	}
	cores := min(1., w.Quota)
	if d.cores != cores || d.scope != w.Scope {
		*d = Demand{cores: cores, scope: w.Scope, stages: make(map[int]stage)}
	}
	if pods != d.pods {
		delete(d.stages, pods)
	}
	s := d.stages[pods]
	s.cpu += w.CPUSeconds
	s.acked += w.Acked
	d.stages[pods] = s
	d.pods = pods
	d.lastUS = 1e6 * w.CPUSeconds / float64(w.Acked)
	d.rate = float64(w.Acked) / w.Seconds
	return true
}

// Fit returns alpha and beta in microseconds for alpha + beta/pods.
func (d *Demand) Fit() (float64, float64, bool) {
	if len(d.stages) < 2 {
		return 0, 0, false
	}
	var x, y, xx, xy float64
	for n, s := range d.stages {
		a, b := 1/float64(n), 1e6*s.cpu/float64(s.acked)
		x += a
		y += b
		xx += a * a
		xy += a * b
	}
	k := float64(len(d.stages))
	b := (k*xy - x*y) / (k*xx - x*x)
	a := (y - b*x) / k
	if !positive(a) || !(b >= 0) || math.IsInf(b, 0) {
		return 0, 0, false
	}
	return a, b, true
}

// Cost uses the latest observation as the anchor, transferring only the ratio.
func (d *Demand) Cost(target int) (float64, bool) {
	if target < 1 || d.pods == 0 {
		return 0, false
	}
	cost := d.lastUS
	if a, b, ok := d.Fit(); ok {
		cost *= (a + b/float64(target)) / (a + b/float64(d.pods))
	}
	return cost, positive(cost)
}

// Predict clamps the queue estimate to the available Redis CPU budget.
// Without a hardware profile use the current per-worker rate as a linear
// upper bound for scale-up, never inferring scale-down from that bound.
func (d *Demand) Predict(target int, queueRate float64) (float64, bool) {
	cost, ok := d.Cost(target)
	if !ok {
		return 0, false
	}
	if queueRate == 0 && target > d.pods {
		queueRate = d.rate * float64(target) / float64(d.pods)
	}
	if !positive(queueRate) {
		return 0, false
	}
	rate := min(queueRate, d.cores*1e6/cost)
	return rate, positive(rate)
}
