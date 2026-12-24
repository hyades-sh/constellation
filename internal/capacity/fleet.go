package capacity

import (
	"fmt"
	"math"
)

// Fleet is a measurement of a whole consumer group. CycleMS is the interval
// between group completions. WorkerMS includes time spent in the shared queue.
type Fleet struct {
	Replicas  int     `json:"replicas"`
	Placement string  `json:"placement"`
	Identity  string  `json:"identity"`
	EndUS     int64   `json:"endUS"`
	Seconds   float64 `json:"seconds"`
	Acked     int64   `json:"acked"`
	Rate      float64 `json:"msgPerSec"`
	Cost      Cost    `json:"cost"`
	WorkerMS  float64 `json:"workerMS"`
	Cycles    float64 `json:"cyclesPerMessage,omitempty"`
	ServiceMS float64 `json:"redisMS,omitempty"`
	Calls     float64 `json:"callsPerMessage,omitempty"`
}

// FitPlacement estimates one common non-CPU delay above the fastest occupied
// host's network path. The shared queue is evaluated inside the fit, so its
// waiting time is never charged twice. This is a fit, not a held-out score.
func (f Fleet) FitPlacement(nodes []string, hardware map[string]Node) (PlacementProfile, error) {
	var p PlacementProfile
	if len(nodes) != f.Replicas || len(nodes) < 2 || !positive(f.Cycles) || !positive(f.Rate) || !positive(f.ServiceMS) || !positive(f.Calls) || !positive(f.WorkerMS) {
		return p, fmt.Errorf("missing frequency or isolated Redis measurements")
	}
	fastest := math.Inf(1)
	for _, name := range nodes {
		h := hardware[name]
		if len(h.Curve) != 1 || !positive(h.Curve[0].MHz) || !positive(h.PingMS) {
			return p, fmt.Errorf("missing hardware for %s", name)
		}
		fastest = min(fastest, h.PingMS)
	}
	p.ServiceMS = f.ServiceMS
	p.Workers = map[string]Worker{}
	build := func(extra float64) {
		for name, h := range hardware {
			delay := f.ServiceMS + extra + f.Calls*(h.PingMS-fastest)
			if delay < f.ServiceMS || len(h.Curve) != 1 || !positive(h.Curve[0].MHz) || !positive(h.PingMS) {
				delete(p.Workers, name)
				continue
			}
			freq := h.Curve[0].MHz
			p.Workers[name] = Worker{CPUms: f.Cycles / (1000 * freq), ReferenceMHz: freq, Curve: h.Curve, DelayMS: delay}
		}
	}
	lo, hi := 0., f.WorkerMS
	build(lo)
	ceiling, err := p.Rate(nodes)
	if err != nil {
		return PlacementProfile{}, err
	}
	if ceiling < f.Rate*(1-1e-8) {
		return PlacementProfile{}, fmt.Errorf("measured rate exceeds the model's service bound")
	}
	for range 40 {
		mid := (lo + hi) / 2
		build(mid)
		rate, err := p.Rate(nodes)
		if err != nil {
			return PlacementProfile{}, err
		}
		if rate > f.Rate {
			lo = mid
		} else {
			hi = mid
		}
	}
	build(hi)
	return p, nil
}

// For large populations the exact queue recurrence can have exponentially
// many states. Approximate the queue seen by a returning worker as (N-1)/N
// times the full queue (proportional population approximation). Solve its
// mean occupancy in [0,N] without enumerating replica combinations.
func (m PlacementProfile) largeRate(nodes []string) (float64, error) {
	if !positive(m.ServiceMS) {
		return 0, fmt.Errorf("invalid Redis service")
	}
	type class struct {
		worker Worker
		count  int
	}
	byNode := map[string]int{}
	var classes []class
	for _, name := range nodes {
		i, ok := byNode[name]
		if !ok {
			w, exists := m.Workers[name]
			if !exists {
				return 0, fmt.Errorf("missing worker profile for %s", name)
			}
			if err := (Profile{ServiceMS: m.ServiceMS, Workers: []Worker{w}}).Validate(); err != nil {
				return 0, err
			}
			i = len(classes)
			byNode[name] = i
			classes = append(classes, class{worker: w})
		}
		classes[i].count++
	}
	n := float64(len(nodes))
	lo, hi := 0., n
	var rate float64
	for range 48 {
		q := (lo + hi) / 2
		wait := m.ServiceMS * q * (n - 1) / n
		rate = 0
		for _, c := range classes {
			rate += float64(c.count) * c.worker.rate(wait)
		}
		if rate*(m.ServiceMS+wait)/1000 > q {
			lo = q
		} else {
			hi = q
		}
	}
	if !positive(rate) {
		return 0, fmt.Errorf("invalid rate")
	}
	return rate, nil
}
