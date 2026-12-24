package capacity

import (
	"cmp"
	"fmt"
	"math"
	"slices"
)

// FitCurve pools adjacent violations of a monotone busy/frequency curve.
// Duplicate duty cycles receive equal weight before interpolation.
func FitCurve(samples []Point) ([]Point, error) {
	if len(samples) == 0 {
		return nil, fmt.Errorf("no CPU samples")
	}
	points := slices.Clone(samples)
	slices.SortFunc(points, func(a, b Point) int { return cmp.Compare(a.BusyPct, b.BusyPct) })
	type block struct {
		first, last int
		sum         float64
	}
	avg := func(b block) float64 { return b.sum / float64(b.last-b.first+1) }
	var blocks []block
	for i, p := range points {
		if !(p.BusyPct >= 0 && p.BusyPct <= 100) || !positive(p.MHz) {
			return nil, fmt.Errorf("invalid CPU sample")
		}
		b := block{i, i, p.MHz}
		for len(blocks) > 0 {
			a := blocks[len(blocks)-1]
			if points[a.last].BusyPct < points[b.first].BusyPct && avg(a) <= avg(b) {
				break
			}
			blocks = blocks[:len(blocks)-1]
			b.first = a.first
			b.sum += a.sum
		}
		blocks = append(blocks, b)
	}
	var out []Point
	for _, b := range blocks {
		for _, p := range points[b.first : b.last+1] {
			if len(out) == 0 || p.BusyPct != out[len(out)-1].BusyPct {
				out = append(out, Point{p.BusyPct, avg(b)})
			}
		}
	}
	return out, nil
}

type Node struct {
	Curve  []Point
	PingMS float64
}

// Reference describes the same interval for one serial worker and a dedicated Redis.
type Reference struct {
	Batch                                  int
	Seconds, CPUSeconds, MHz, RedisSeconds float64
	Acked, Calls                           int64
}

// Transfer keeps CPU work constant in cycles. Only the difference in
// per-command RTT is added; the source cycle already includes local latency.
func (r Reference) Transfer(source, target Node) (Profile, error) {
	if !positive(r.Seconds) || !positive(r.CPUSeconds) || r.CPUSeconds >= r.Seconds || !positive(r.MHz) || !positive(r.RedisSeconds) || r.Acked <= 0 || r.Calls <= 0 || !positive(source.PingMS) || !positive(target.PingMS) {
		return Profile{}, fmt.Errorf("incomplete application measurements")
	}
	ms := 1000 / float64(r.Acked)
	service := ms * r.RedisSeconds
	wait := ms*(r.Seconds-r.CPUSeconds) + float64(r.Calls)/float64(r.Acked)*(target.PingMS-source.PingMS)
	if wait < service || math.IsNaN(wait) {
		return Profile{}, fmt.Errorf("estimated delay below Redis demand")
	}
	p := Profile{ServiceMS: service, Workers: []Worker{{CPUms: ms * r.CPUSeconds, ReferenceMHz: r.MHz, DelayMS: wait, Curve: target.Curve}}}
	return p, p.Validate()
}
