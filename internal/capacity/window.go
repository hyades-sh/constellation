package capacity

// CostSlice contains totals, not per-ACK means. Zero-ACK seconds still
// consume time and resources and must be included in the rolling estimate.
type CostSlice struct {
	ACK                 int64
	ElapsedMS, CPU, GPU float64
}

type CountEstimate struct {
	Cost
	ACK     int64   `json:"acked"`
	Seconds float64 `json:"seconds"`
	Reached bool    `json:"reached"`
}

// CountWindow uses the shortest suffix of whole one-second samples that
// reaches the ACK target. Insufficient history is explicitly marked.
type CountWindow struct {
	samples []CostSlice
}

func (w *CountWindow) Add(s CostSlice, limit int) {
	if limit < 1 {
		w.samples = nil
		return
	}
	w.samples = append(w.samples, s)
	if len(w.samples) > limit {
		w.samples = w.samples[len(w.samples)-limit:]
	}
}

func (w CountWindow) Estimate(target int64) *CountEstimate {
	if target <= 0 {
		return nil
	}
	var sum CostSlice
	for i := len(w.samples) - 1; i >= 0 && sum.ACK < target; i-- {
		s := w.samples[i]
		sum.ACK += s.ACK
		sum.ElapsedMS += s.ElapsedMS
		sum.CPU += s.CPU
		sum.GPU += s.GPU
	}
	if sum.ACK <= 0 || !positive(sum.ElapsedMS) {
		return nil
	}
	n := float64(sum.ACK)
	return &CountEstimate{Cost: Cost{CycleMS: sum.ElapsedMS / n, CPUMS: sum.CPU / n, GPUMS: sum.GPU / n}, ACK: sum.ACK, Seconds: sum.ElapsedMS / 1000, Reached: sum.ACK >= target}
}
