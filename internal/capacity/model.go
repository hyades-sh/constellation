// Package capacity predicts saturated consumer throughput in messages per second.
package capacity

import (
	"fmt"
	"math"
)

func positive(x float64) bool { return x > 0 && !math.IsInf(x, 0) }

// Point is a sample from a monotone CPU duty-cycle curve.
type Point struct {
	BusyPct float64 `json:"busy_pct"`
	MHz     float64 `json:"mhz"`
}

// Worker describes one serial consumer class. Delay includes uncontended Redis service.
type Worker struct {
	CPUms        float64 `json:"cpu_ms"`
	ReferenceMHz float64 `json:"reference_mhz"`
	DelayMS      float64 `json:"delay_ms"`
	Curve        []Point `json:"curve"`
}

// Profile describes a batch and a proposed placement. Order lists the worker
// class index of each successive replica. A single class needs no order.
type Profile struct {
	ServiceMS float64  `json:"service_ms"`
	Workers   []Worker `json:"workers"`
	Order     []int    `json:"order"`
}

// Bound the state space to the eight-replica policy horizon.
const maxClasses = 8

func (p Profile) Validate() error {
	if !positive(p.ServiceMS) || len(p.Workers) < 1 || len(p.Workers) > maxClasses || (len(p.Workers) > 1 && len(p.Order) == 0) {
		return fmt.Errorf("expected positive service_ms and one worker class or up to eight with an order")
	}
	for _, i := range p.Order {
		if i < 0 || i >= len(p.Workers) {
			return fmt.Errorf("unknown worker class %d", i)
		}
	}
	for _, w := range p.Workers {
		if !positive(w.CPUms) || !positive(w.ReferenceMHz) || !positive(w.DelayMS) || w.DelayMS < p.ServiceMS || len(w.Curve) == 0 {
			return fmt.Errorf("invalid worker CPU, frequency or delay")
		}
		for i, s := range w.Curve {
			if !positive(s.MHz) || !(s.BusyPct >= 0 && s.BusyPct <= 100) || i > 0 && (w.Curve[i-1].BusyPct >= s.BusyPct || w.Curve[i-1].MHz > s.MHz) {
				return fmt.Errorf("invalid frequency curve at point %d", i)
			}
		}
	}
	return nil
}

func (w Worker) frequency(busy float64) float64 {
	for i, s := range w.Curve {
		if busy <= s.BusyPct {
			if i == 0 {
				return s.MHz
			}
			prev := w.Curve[i-1]
			return prev.MHz + (busy-prev.BusyPct)*(s.MHz-prev.MHz)/(s.BusyPct-prev.BusyPct)
		}
	}
	return w.Curve[len(w.Curve)-1].MHz
}

func (w Worker) rate(extraMS float64) float64 {
	work := w.CPUms * w.ReferenceMHz
	wait := w.DelayMS + extraMS
	lo, hi := w.Curve[0].MHz, w.Curve[len(w.Curve)-1].MHz
	for range 60 {
		if lo == hi {
			break
		}
		f := (lo + hi) / 2
		if w.frequency(100*work/(work+wait*f)) > f {
			lo = f
		} else {
			hi = f
		}
	}
	return 1000 / (work/((lo+hi)/2) + wait)
}

// Rates evaluates the shared queue once for all prefixes of the placement.
// Index zero represents no pods. A finite order limits the forecast horizon.
func (p Profile) Rates(maxPods int) ([]float64, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if maxPods < 1 {
		return nil, fmt.Errorf("invalid pod limit")
	}
	if len(p.Order) > 0 {
		maxPods = min(maxPods, len(p.Order))
	}
	type result struct{ rate, queue float64 }
	memo := map[[maxClasses]int]result{}
	var solve func([maxClasses]int) result
	solve = func(counts [maxClasses]int) result {
		if v, ok := memo[counts]; ok {
			return v
		}
		var v result
		for i, n := range counts {
			if n == 0 {
				continue
			}
			prior := counts
			prior[i]--
			wait := p.ServiceMS * solve(prior).queue
			rate := float64(n) * p.Workers[i].rate(wait)
			v.rate += rate
			v.queue += rate * (p.ServiceMS + wait) / 1000
		}
		memo[counts] = v
		return v
	}
	rates := make([]float64, maxPods+1)
	var counts [maxClasses]int
	for n := 1; n <= maxPods; n++ {
		i := 0
		if len(p.Order) > 0 {
			i = p.Order[n-1]
		}
		counts[i]++
		rates[n] = solve(counts).rate
		if !positive(rates[n]) {
			return nil, fmt.Errorf("invalid throughput at %d pods", n)
		}
	}
	return rates, nil
}

// PlacementProfile binds archived measurements to one workload and Redis placement.
type PlacementProfile struct {
	Revision  string            `json:"revision"`
	RedisNode string            `json:"redis_node"`
	Quota     float64           `json:"quota"`
	Batch     int               `json:"batch"`
	ServiceMS float64           `json:"service_ms"`
	Workers   map[string]Worker `json:"workers"`
}

// Rate predicts the current placement without consulting measured throughput.
func (m PlacementProfile) Rate(nodes []string) (float64, error) {
	if len(nodes) > maxClasses {
		return m.largeRate(nodes)
	}
	if len(nodes) == 0 {
		return 0, fmt.Errorf("unsupported placement size %d", len(nodes))
	}
	p := Profile{ServiceMS: m.ServiceMS}
	classes := map[string]int{}
	for _, node := range nodes {
		i, ok := classes[node]
		if !ok {
			w, found := m.Workers[node]
			if !found {
				return 0, fmt.Errorf("missing worker profile for %s", node)
			}
			i = len(p.Workers)
			classes[node] = i
			p.Workers = append(p.Workers, w)
		}
		p.Order = append(p.Order, i)
	}
	rates, err := p.Rates(len(nodes))
	if err != nil {
		return 0, err
	}
	return rates[len(nodes)], nil
}
