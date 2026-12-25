package capacity

import (
	"math"
	"time"
)

const (
	minRateIntervals = 3
	maxRateIntervals = 100
)

type completionInterval struct {
	seconds float64
	acked   int64
}

// RateEstimator measures sustained throughput from the intervals between
// completions while workers are continuously busy. Zero-completion ticks stay
// inside the elapsed interval so slow jobs are not biased upward. A rate is
// accepted once the relative standard error of the per-job duration drops
// below margin.
type RateEstimator struct {
	margin    float64
	intervals []completionInterval

	busySeen  bool
	anchored  bool
	anchorAt  time.Time
	anchorAck int64
	lastAt    time.Time
	lastAck   int64

	confirmed    float64
	confirmedErr float64
	confirmedT   float64
	confirmedSD  float64

	drift    []completionInterval
	driftDir int // +1 slower, -1 faster
}

// NewRateEstimator creates an estimator that accepts a rate when its relative
// standard error is below margin (default 0.10).
func NewRateEstimator(margin float64) *RateEstimator {
	if margin <= 0 || math.IsNaN(margin) || math.IsInf(margin, 0) {
		margin = 0.1
	}
	return &RateEstimator{margin: margin}
}

// Reset clears all collected intervals and any confirmed rate. Call this when
// placement, batch size, or Redis identity changes.
func (e *RateEstimator) Reset() {
	m := e.margin
	*e = RateEstimator{margin: m}
}

// Pause ends the current continuous busy stretch without discarding previously
// completed intervals or a confirmed rate. Call this when workers are idle,
// scaling, or a reading gap occurs.
func (e *RateEstimator) Pause() {
	e.busySeen = false
	e.anchored = false
}

// Observe feeds one reading from the polling loop. When busy is false the
// current busy stretch is paused so idle time is never counted as work time.
func (e *RateEstimator) Observe(at time.Time, acked int64, busy bool) {
	if !busy {
		e.Pause()
		return
	}
	if e.busySeen {
		if acked < e.lastAck {
			e.Reset()
			return
		}
		if !at.After(e.lastAt) {
			return
		}
	}
	if !e.busySeen {
		e.busySeen = true
		e.anchored = false
		e.lastAt = at
		e.lastAck = acked
		return
	}
	prevAck := e.lastAck
	e.lastAt = at
	e.lastAck = acked
	if acked == prevAck {
		return
	}
	if !e.anchored {
		// Anchor on the first completion in a busy stretch so a job that was
		// already in flight before busy started does not shorten the first interval.
		e.anchored = true
		e.anchorAt = at
		e.anchorAck = acked
		return
	}
	dt := at.Sub(e.anchorAt).Seconds()
	dAck := acked - e.anchorAck
	e.anchorAt = at
	e.anchorAck = acked
	if dt <= 0 || dAck <= 0 {
		return
	}
	e.record(completionInterval{seconds: dt, acked: dAck})
}

func (e *RateEstimator) record(iv completionInterval) {
	ivT := iv.seconds / float64(iv.acked)
	if e.confirmed > 0 {
		// Require minRateIntervals consecutive out-of-band intervals before
		// declaring a regime change so a single quantized 1 s tick never
		// triggers a false slowdown or speedup. Cap the downward band at half
		// of confirmedT so a high-variance transition can never block speedups.
		slowBand := math.Max(e.confirmedT*e.margin, 2*e.confirmedSD)
		fastBand := math.Min(e.confirmedT*0.5, slowBand)
		dir := 0
		switch {
		case ivT > e.confirmedT+slowBand:
			dir = 1 // slower
		case ivT < e.confirmedT-fastBand:
			dir = -1 // faster
		}
		if dir != 0 {
			if e.driftDir != dir {
				e.drift = nil
				e.driftDir = dir
			}
			e.drift = append(e.drift, iv)
			if len(e.drift) >= minRateIntervals {
				e.intervals = e.drift
				e.drift = nil
				e.driftDir = 0
				var sec float64
				var ack int64
				for _, s := range e.intervals {
					sec += s.seconds
					ack += s.acked
				}
				e.confirmed = float64(ack) / sec
				e.confirmedT = sec / float64(ack)
				e.confirmedSD = 0
				e.confirmedErr = e.margin
				e.recompute()
				return
			}
		} else {
			e.drift = nil
			e.driftDir = 0
		}
	}
	e.intervals = append(e.intervals, iv)
	if len(e.intervals) > maxRateIntervals {
		e.intervals = e.intervals[1:]
	}
	e.recompute()
}

func (e *RateEstimator) recompute() {
	k := len(e.intervals)
	if k < minRateIntervals {
		return
	}
	var totalSec float64
	var totalAck int64
	for _, s := range e.intervals {
		totalSec += s.seconds
		totalAck += s.acked
	}
	if totalSec <= 0 || totalAck <= 0 {
		return
	}
	meanT := totalSec / float64(totalAck)
	var sumSq float64
	for _, s := range e.intervals {
		d := s.seconds/float64(s.acked) - meanT
		sumSq += d * d
	}
	sdT := math.Sqrt(sumSq / float64(k-1))
	seT := sdT / math.Sqrt(float64(k))
	relErr := seT / meanT
	if relErr < e.margin {
		e.confirmed = float64(totalAck) / totalSec
		e.confirmedT = meanT
		e.confirmedSD = sdT
		e.confirmedErr = relErr
	}
}

// Rate reports the confirmed capacity in messages/s, or (0, false) while the
// estimate error is still above the margin.
func (e *RateEstimator) Rate() (float64, bool) {
	return e.confirmed, e.confirmed > 0
}

// RelativeError reports the relative standard error of the confirmed rate.
func (e *RateEstimator) RelativeError() float64 {
	return e.confirmedErr
}

// Samples reports how many completion intervals are currently retained.
func (e *RateEstimator) Samples() int {
	return len(e.intervals)
}
