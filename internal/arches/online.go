package arches

import (
	"fmt"
	"math"
	"slices"

	"github.com/hyades-sh/constellation/internal/capacity"
)

type onlineCapacity struct {
	profiles    [][]float64
	demand      []capacity.Demand
	active      []bool
	scope       string
	quota       float64
	samples     [][][]float64
	lastBacklog float64
	seen        bool
}

// NewOnline starts with no offline measurements. Use one controller per app and cluster.
func NewOnline(b *Bundle, opts Options) (*Arches, error) {
	batches := batchList(opts.FixedBatch)
	maxPods := resolveMaxPods(b, opts.MaxPods)
	c := Capacity{Table: make([][]float64, len(batches))}
	o := &onlineCapacity{
		profiles: make([][]float64, len(batches)),
		demand:   make([]capacity.Demand, len(batches)),
		active:   make([]bool, len(batches)),
		samples:  make([][][]float64, len(batches)),
	}
	for i := range c.Table {
		c.Table[i] = make([]float64, maxPods+1)
		o.samples[i] = make([][]float64, maxPods+1)
	}
	a, err := newController(b, c, opts)
	if err != nil {
		return nil, err
	}
	a.online = o
	for batch, p := range opts.Profiles {
		if err := a.SetProfile(batch, p); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// EstimatedCapacity reports measured messages/s, never extrapolating to unseen batch and replica combinations.
func (a *Arches) EstimatedCapacity(batch, pods int) (float64, bool) {
	i := slices.Index(a.batches, batch)
	if i < 0 || pods < 1 || pods > a.maxPods {
		return 0, false
	}
	v := a.capacity.Table[i][pods]
	return v, v > 0
}

// ForecastCapacity estimates a candidate placement separately from measured capacity.
func (a *Arches) ForecastCapacity(batch, pods int) (float64, bool) {
	o := a.online
	i := slices.Index(a.batches, batch)
	if o == nil || i < 0 || pods < 1 || pods > a.maxPods {
		return 0, false
	}
	var rate float64
	if len(o.profiles[i]) > pods {
		rate = o.profiles[i][pods]
	}
	if o.active[i] {
		return o.demand[i].Predict(pods, rate)
	}
	return rate, rate > 0
}

// Waiting reports whether messages wait long enough to matter: at least Margin of the SLO.
func (a *Arches) Waiting(m Metrics) bool { return a.waitMS(m) >= a.opts.Margin*a.opts.SLOMS }

// waitMS estimates how long a new message waits: the backlog beyond what the consumers may already
// hold (one batch each), at the completion rate of the last interval.
func (a *Arches) waitMS(m Metrics) float64 {
	waiting := m.Backlog - float64(m.ReadyPods*m.BatchSize)
	if waiting <= 0 {
		return 0
	}
	if m.CompletedMsgS <= 0 {
		return math.Inf(1)
	}
	return 1000 * waiting / m.CompletedMsgS
}

// onlineFloor is the capacity floor of a controller that learns its table while running. A growing
// backlog asks for one more replica only if the wait uses up at least Margin of the SLO: the few
// messages in flight go up and down in every interval.
func (a *Arches) onlineFloor(m Metrics, target int) int {
	o, b := a.online, a.bundle
	maxPods := a.maxPods
	n := m.ReadyPods
	i := slices.Index(a.batches, m.BatchSize)
	rate := m.CompletedMsgS
	clear(o.active)
	if m.Redis != nil && (m.Redis.Scope != o.scope || m.Redis.Quota != o.quota) {
		o.scope, o.quota = m.Redis.Scope, m.Redis.Quota
		clear(o.demand)
		for j := range o.samples {
			clear(o.samples[j])
			clear(a.capacity.Table[j])
		}
	}
	if m.CapacityMsgS != nil {
		if i >= 0 && n >= b.MinPods && n <= maxPods && n == m.DesiredPods {
			if m.Saturated && m.Redis != nil {
				o.active[i] = o.demand[i].Observe(n, *m.Redis)
			}
			if capRate := *m.CapacityMsgS; capRate > 0 && !math.IsInf(capRate, 0) {
				previous := a.capacity.Table[i][n]
				if previous > 0 && capRate < previous*(1-a.opts.Margin) {
					clear(o.samples[i])
					clear(a.capacity.Table[i])
					o.demand[i] = capacity.Demand{}
				}
				a.capacity.Table[i][n] = capRate
			}
		}
	} else if m.Saturated && i >= 0 && n >= b.MinPods && n <= maxPods && n == m.DesiredPods && rate > 0 && !math.IsInf(rate, 0) {
		// A sharp drop in a busy interval makes the old estimate unsafe.
		// Discard pre-drop samples so a single rebound cannot undo the drop.
		const dropFraction = 0.20
		previous := a.capacity.Table[i][n]
		s := append(o.samples[i][n], rate)
		if previous > 0 && rate <= previous*(1-dropFraction) {
			clear(o.samples[i])
			clear(a.capacity.Table[i])
			o.demand[i] = capacity.Demand{}
			a.capacity.Table[i][n] = rate
			s = []float64{rate}
		}
		if len(s) > 3 {
			s = s[1:]
		}
		if m.Redis != nil {
			o.active[i] = o.demand[i].Observe(n, *m.Redis)
		}
		o.samples[i][n] = s
		if len(s) == 3 {
			sorted := slices.Clone(s)
			slices.Sort(sorted)
			a.capacity.Table[i][n] = sorted[1]
		}
	}
	growing := o.seen && m.Backlog > o.lastBacklog && a.Waiting(m)
	o.lastBacklog, o.seen = m.Backlog, true
	current := min(maxPods, max(b.MinPods, n, m.DesiredPods))
	need := a.RequiredRate(m)
	if need == 0 {
		return b.MinPods
	}
	floor := current
	currentRate := a.capacity.Table[target][current]
	if currentRate == 0 && len(o.profiles[target]) > current {
		currentRate, _ = a.ForecastCapacity(a.batches[target], current)
	}
	if currentRate > 0 && currentRate < need && n == m.DesiredPods {
		floor = min(current+1, maxPods)
	}
	for p := b.MinPods; p <= maxPods; p++ {
		v := a.capacity.Table[target][p]
		// Use forecasts only for unmeasured scale-up candidates. Never stack
		// a prediction on a pending scale or replace a measured cell.
		if v == 0 && p > current && n == m.DesiredPods && floor > current {
			v, _ = a.ForecastCapacity(a.batches[target], p)
		}
		if v >= need {
			floor = p
			break
		}
	}
	// Do not stack extra replicas while a previous scale-up is pending.
	if m.Backlog > 0 && (growing || m.OldestAgeMS >= a.opts.SLOMS/(1+a.opts.Margin)) {
		floor = max(floor, current)
		if n == m.DesiredPods {
			floor = max(floor, min(current+1, maxPods))
		}
	}
	return floor
}

// SetProfile replaces the model for one batch without overwriting observations.
func (a *Arches) SetProfile(batch int, p capacity.Profile) error {
	i := slices.Index(a.batches, batch)
	if a.online == nil || i < 0 {
		return fmt.Errorf("invalid online profile batch %d", batch)
	}
	rates, err := p.Rates(a.maxPods)
	if err != nil {
		return fmt.Errorf("batch %d: %w", batch, err)
	}
	a.online.profiles[i] = rates
	return nil
}

// ClearProfile disables a stale placement estimate.
func (a *Arches) ClearProfile(batch int) {
	if i := slices.Index(a.batches, batch); i >= 0 && a.online != nil {
		a.online.profiles[i] = nil
	}
}
