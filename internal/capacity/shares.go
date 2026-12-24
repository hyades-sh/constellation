package capacity

// GroupCounter uses consistent delivery counters (entries-read + lag, lag, pending).
// It assumes explicit ACKs and no removal of unprocessed entries or group resets.
type GroupCounter struct {
	Added   int64
	Lag     *int64
	Pending int64
}

func (g GroupCounter) Completed() (int64, bool) {
	if g.Lag == nil || *g.Lag < 0 || g.Pending < 0 || g.Added < *g.Lag || g.Pending > g.Added-*g.Lag {
		return 0, false
	}
	return g.Added - *g.Lag - g.Pending, true
}

// PodWork covers the same time interval as the aggregate completion rate.
// MHz is CPU-time weighted. The model assumes equal cycles per completion.
type PodWork struct {
	Seconds float64
	CPU     float64
	MHz     float64
}

func Shares(total float64, pods map[string]PodWork) (map[string]float64, bool) {
	if !positive(total) || len(pods) == 0 {
		return nil, false
	}
	rates := make(map[string]float64, len(pods))
	var sum float64
	for name, p := range pods {
		if name == "" || !positive(p.Seconds) || !positive(p.CPU) || !positive(p.MHz) {
			return nil, false
		}
		rates[name] = p.CPU * p.MHz / p.Seconds
		sum += rates[name]
	}
	if !positive(sum) {
		return nil, false
	}
	for name, w := range rates {
		rates[name] = total * (w / sum)
	}
	return rates, true
}
