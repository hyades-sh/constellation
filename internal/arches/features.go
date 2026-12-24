package arches

import (
	"math"
	"slices"
)

// Scales of the features (features.py). Changing them needs new models and a new feature version.
const (
	rateScale    = 1000.0 // messages/s
	backlogScale = 1000.0 // messages
	ageScaleMS   = 1000.0
)

// observation is the experts' input: nine features of one step, as float32 like numpy computes them
// (float64 arithmetic, then a cast).
func observation(m Metrics, peak1m, peak5m float64, maxPods int) [nFeatures]float32 {
	mp := float64(maxPods)
	return [nFeatures]float32{
		float32(math.Log1p(m.IncomingMsgS / rateScale)),
		float32(math.Log1p(peak1m / rateScale)),
		float32(math.Log1p(peak5m / rateScale)),
		float32(math.Log1p(m.CompletedMsgS / rateScale)),
		float32(math.Log1p(m.Backlog / backlogScale)),
		float32(math.Log1p(m.OldestAgeMS / ageScaleMS)),
		float32(float64(m.ReadyPods) / mp),
		float32(float64(m.DesiredPods) / mp),
		float32(float64(m.BatchSize) / float64(slices.Max(BatchSizes))),
	}
}

// peakTracker is the highest incoming rate of the last 1 and 5 minutes, the current step included.
type peakTracker struct {
	oneMinute int
	history   []float64 // last five minutes
	size      int
}

func newPeakTracker(stepSeconds float64) *peakTracker {
	return &peakTracker{oneMinute: max(1, int(math.Round(60/stepSeconds))), size: max(1, int(math.Round(300/stepSeconds)))}
}

func (p *peakTracker) update(incoming float64) (peak1m, peak5m float64) {
	p.history = append(p.history, incoming)
	if len(p.history) > p.size {
		p.history = p.history[1:]
	}
	recent := p.history[max(0, len(p.history)-p.oneMinute):]
	return slices.Max(recent), slices.Max(p.history)
}
