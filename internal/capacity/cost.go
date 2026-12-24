package capacity

import "math"

// Cost is the mean per completed message in a saturated interval. CPU is
// core time. GPU is sampled device busy time, not kernel time per request.
type Cost struct {
	CycleMS float64 `json:"cycle_ms"`
	CPUMS   float64 `json:"cpu_ms"`
	GPUMS   float64 `json:"gpu_ms,omitempty"`
}

// CostRLS uses intercept-only recursive least squares on equal-length
// interval means. Forgetting is explicit in units of accepted windows.
type CostRLS struct {
	mean   Cost
	weight float64
}

func (m CostRLS) Predict() (Cost, bool) { return m.mean, m.weight > 0 }

func (m *CostRLS) Update(v Cost, halfLife float64) bool {
	if !positive(v.CycleMS) || !positive(v.CPUMS) || !(v.GPUMS >= 0 && v.GPUMS <= v.CycleMS) || !positive(halfLife) {
		return false
	}
	m.weight = math.Exp2(-1/halfLife)*m.weight + 1
	gain := 1 / m.weight
	m.mean.CycleMS += gain * (v.CycleMS - m.mean.CycleMS)
	m.mean.CPUMS += gain * (v.CPUMS - m.mean.CPUMS)
	m.mean.GPUMS += gain * (v.GPUMS - m.mean.GPUMS)
	return true
}

// moments tracks completed windows since the last change (Welford variance).
type moments struct{ mean, m2 float64 }

func (s *moments) add(x, n float64) {
	d := x - s.mean
	s.mean += d / n
	s.m2 += d * (x - s.mean)
}

// direction applies a two-sided Shewhart limit. A one-ACK counting
// difference alone should not trigger a reset on a slow worker.
func (s moments) direction(x, n, sigma float64, acks int64) int {
	sd := math.Sqrt(max(0, s.m2) / (n - 1))
	limit := max(sigma*sd, x/float64(acks))
	if x-s.mean > limit {
		return 1
	}
	if s.mean-x > limit {
		return -1
	}
	return 0
}

// AdaptiveCost restarts the RLS estimate on a joint cycle and CPU shift.
// The current window affects only subsequent predictions.
type AdaptiveCost struct {
	model      CostRLS
	cycle, cpu moments
	n          float64
}

func (a AdaptiveCost) Predict() (Cost, bool) { return a.model.Predict() }

func (a *AdaptiveCost) Observe(v Cost, acks int64, halfLife, sigma float64) (changed, valid bool) {
	if acks <= 0 || !positive(sigma) {
		return false, false
	}
	next := *a
	if a.n >= 3 {
		d := a.cycle.direction(v.CycleMS, a.n, sigma, acks)
		if d != 0 && d == a.cpu.direction(v.CPUMS, a.n, sigma, acks) {
			next = AdaptiveCost{}
			changed = true
		}
	}
	if !next.model.Update(v, halfLife) {
		return false, false
	}
	next.n++
	next.cycle.add(v.CycleMS, next.n)
	next.cpu.add(v.CPUMS, next.n)
	*a = next
	return changed, true
}
