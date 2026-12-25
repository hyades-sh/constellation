package cli

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/kube"
)

// nextWorker is the answer to "is one more worker needed, and where would it help most?". Its plan
// decides the recommendation when it can (see recommend).
type nextWorker struct {
	State         string            `json:"state"` // Evaluated, or Skipped with the reason in Message
	Message       string            `json:"message,omitempty"`
	Needed        *bool             `json:"needed,omitempty"` // current < required; absent if current is unknown
	Current       *float64          `json:"currentMsgPerSec,omitempty"`
	CurrentSource string            `json:"currentSource,omitempty"` // Measured or Model
	Required      float64           `json:"requiredMsgPerSec"`
	Best          string            `json:"bestNode,omitempty"`
	Deficit       *float64          `json:"deficitMsgPerSec,omitempty"` // still missing with the best candidate
	Candidates    []workerCandidate `json:"candidates,omitempty"`
	Unverified    []string          `json:"unverifiedConstraints,omitempty"`
	Plan          *workerPlan       `json:"plan,omitempty"`
}

// workerPlan is the smallest placement, reached from the current one by adding or removing workers
// one at a time, that is forecast to meet the required rate.
type workerPlan struct {
	Replicas int      `json:"replicas"` // in total, current workers included
	Nodes    []string `json:"nodes"`    // one entry per worker
	Forecast float64  `json:"forecastMsgPerSec,omitempty"`
	Meets    bool     `json:"meetsRequired"`
	Message  string   `json:"message,omitempty"` // why the plan stopped short
}

// workerCandidate is the current placement plus one worker on Node.
type workerCandidate struct {
	Node     string   `json:"node"`
	Forecast *float64 `json:"forecastMsgPerSec,omitempty"`
	Gain     *float64 `json:"gainMsgPerSec,omitempty"` // forecast - current
	Source   string   `json:"source,omitempty"`
	Skipped  string   `json:"skipped,omitempty"`
}

func skipNextWorker(format string, args ...any) nextWorker {
	return nextWorker{State: "Skipped", Message: fmt.Sprintf(format, args...)}
}

// key changes when the advice changes, not when only the rates move.
func (n nextWorker) key() string {
	key := fmt.Sprint(n.State, n.Message, n.Needed != nil && *n.Needed, n.Best)
	if p := n.Plan; p != nil {
		key += fmt.Sprint(p.Nodes, p.Meets, p.Message)
	}
	return key
}

// planNextWorker evaluates one more worker on every node. measured is the saturated throughput of
// exactly this placement, or what it completes now if messages wait (0 = not measured); without it the
// model's estimate is the reference if this kind of layout was measured. The same reference is used for
// all candidates. Without any reference the workers keep up at an unknown reserve: the plan adds none
// until messages wait, because a guess that is too low would add workers for nothing. History only holds past placements, so a candidate
// is never scored with its own measurement. A node without history is unknown, not zero.
func planNextWorker(nodes []string, s reading, h *profileHistory, reports map[string]nodeReport,
	fit kube.WorkerFit, measured, required float64, limits planLimits) nextWorker {
	out := nextWorker{State: "Evaluated", Required: required, Unverified: fit.Unverified}
	forecast := func(hosts []string) (capacity.Forecast, error) {
		if h == nil {
			return capacity.Forecast{}, fmt.Errorf("no capacity history yet")
		}
		if rate, ok := h.Measured[strings.Join(slices.Sorted(slices.Values(hosts)), ",")]; ok {
			return capacity.Forecast{Rate: rate, Source: "measured on these nodes"}, nil
		}
		if fit.NeedsGPU {
			models := make([]string, len(hosts))
			for i, host := range hosts {
				m := nodeGPUModel(host, fit, reports)
				if m == "" {
					return capacity.Forecast{}, fmt.Errorf("unknown GPU model on %s", host)
				}
				models[i] = m
			}
			rate, err := (capacity.GPUFleet{Rates: h.GPURates}).Forecast(models)
			if err != nil {
				return capacity.Forecast{}, err
			}
			return capacity.Forecast{Rate: rate, Source: "GPU model rates"}, nil
		}
		for _, host := range hosts {
			if _, ok := reports[host]; !ok {
				return capacity.Forecast{}, fmt.Errorf("no recent profiler report from %s", host)
			}
		}
		return h.Components.Forecast(hosts, s.redisNode, s.quota)
	}
	if measured > 0 {
		out.Current, out.CurrentSource = &measured, "Measured"
	} else if f, err := forecast(nodes); err == nil && !f.Fallback {
		out.Current, out.CurrentSource = &f.Rate, "Model"
	}

	best, fits, known := math.Inf(-1), 0, 0
	full := len(nodes) >= limits.max
	for _, host := range fit.Hosts {
		if full {
			break
		}
		c := workerCandidate{Node: host.Node, Skipped: host.Reason}
		if c.Skipped == "" {
			fits++
			f, err := forecast(append(slices.Clone(nodes), host.Node))
			if err != nil {
				c.Skipped = "capacity unknown: " + err.Error()
			} else {
				known++
				c.Forecast, c.Source = &f.Rate, f.Source
				if out.Current != nil {
					gain := f.Rate - *out.Current
					c.Gain = &gain
					if gain > 0 && f.Rate > best {
						best, out.Best = f.Rate, host.Node
					}
				}
			}
		}
		out.Candidates = append(out.Candidates, c)
	}

	if out.Current != nil {
		needed := *out.Current < required
		deficit := max(0, required-max(*out.Current, best))
		out.Needed, out.Deficit = &needed, &deficit
		out.Plan = planWorkers(nodes, fit, forecast, *out.Current, required, limits)
	} else if !limits.waiting {
		out.Plan = planWorkers(nodes, fit, forecast, required, required, limits)
		if out.Plan.Replicas == len(nodes) {
			out.Plan.Forecast = 0
			out.Plan.Message = "workers keep up; their capacity on these nodes was not measured yet"
		}
	}
	switch {
	case full:
		out.Message = fmt.Sprintf("limit of %d workers reached", limits.max)
	case fits == 0:
		out.Message = "one more worker fits on no node"
	case known == 0:
		out.Message = "no node that fits has a capacity forecast"
	case out.Current == nil:
		out.Message = "current capacity unknown, gains cannot be computed"
	case out.Best == "":
		out.Message = "no candidate is forecast to add throughput"
	}
	return out
}

// planLimits bounds a plan. settled is the highest required rate of the last settleTime: a plan
// removes workers only if fewer would have been enough for all of it. +Inf until that much time was
// observed, so nothing is removed.
type planLimits struct {
	min, max int
	settled  float64
	waiting  bool // messages wait: workers of unknown capacity do not pass for sufficient
}

// settleTime is how long the demand must have been low before the plan removes workers.
const settleTime = time.Minute

// demandWindow holds the required rates of the last settleTime.
type demandWindow []struct {
	at   time.Time
	rate float64
}

// add records a rate and returns the highest one of the window, +Inf while it is shorter than
// settleTime.
func (d *demandWindow) add(now time.Time, rate float64) float64 {
	*d = append(*d, struct {
		at   time.Time
		rate float64
	}{now, rate})
	// Keep one entry from before the window: it proves that the window is covered.
	for len(*d) > 1 && now.Sub((*d)[1].at) >= settleTime {
		*d = (*d)[1:]
	}
	if now.Sub((*d)[0].at) < settleTime {
		return math.Inf(1)
	}
	peak := 0.
	for _, v := range *d {
		peak = max(peak, v.rate)
	}
	return peak
}

// planWorkers adds one worker at a time on the node with the highest forecast while the required rate
// is not met. It evaluates the whole placement again after each, because each worker changes the load
// on Redis and the space on its node. A fallback forecast may choose the next node, but the plan stops
// there: its rate is too uncertain to decide how many more are needed. If the rate is met, it looks for
// a smaller placement.
func planWorkers(nodes []string, fit kube.WorkerFit, forecast func([]string) (capacity.Forecast, error),
	current, required float64, limits planLimits) *workerPlan {
	p := &workerPlan{Nodes: slices.Clone(nodes), Forecast: current, Meets: current >= required}
	if p.Meets && !math.IsInf(limits.settled, 1) {
		if rest, rate := smallest(nodes, forecast, limits); rest != nil {
			p.Nodes, p.Forecast = rest, rate
		}
	}

	room := map[string]int{}
	for _, h := range fit.Hosts {
		room[h.Node] = h.Room
	}
	for !p.Meets {
		if len(p.Nodes) >= limits.max {
			p.Message = fmt.Sprintf("limit of %d workers reached", limits.max)
			break
		}
		node, best := "", capacity.Forecast{Rate: p.Forecast}
		for _, h := range fit.Hosts {
			if room[h.Node] < 1 {
				continue
			}
			if f, err := forecast(append(slices.Clone(p.Nodes), h.Node)); err == nil && f.Rate > best.Rate {
				node, best = h.Node, f
			}
		}
		if node == "" {
			p.Message = "no node is forecast to add throughput"
			break
		}
		room[node]--
		p.Nodes, p.Forecast = append(p.Nodes, node), best.Rate
		if best.Fallback {
			p.Message = "stopped at " + node + ": layout not measured yet, plan again once it has run"
			break
		}
		p.Meets = p.Forecast >= required
	}
	p.Replicas = len(p.Nodes)
	return p
}

// recommend combines both answers: the plan's count if the plan meets the required rate, else the
// ARCHES count, or the plan's if that is larger. A plan only meets the rate with measured capacity
// or forecasts from layouts that were measured.
func recommend(arches int, p *workerPlan, lowest, highest int) (int, string) {
	n, source := arches, "ARCHES"
	if p != nil && (p.Meets || p.Replicas > arches) {
		n, source = p.Replicas, "Plan"
	}
	return min(highest, max(lowest, n)), source
}

// smallest finds the fewest of the current workers that would have met the settled rate, the fastest
// ones if several do; nil if none may go. Only layouts that were measured count, never a fallback or a
// missing forecast. It looks at every subset: counts in between may never have been measured.
func smallest(nodes []string, forecast func([]string) (capacity.Forecast, error), limits planLimits) ([]string, float64) {
	if len(nodes) > limits.max {
		return nil, 0 // too many subsets, and outside the policy range
	}
	var best []string
	var rate float64
	seen := map[string]bool{}
	for mask := 1; mask < 1<<len(nodes)-1; mask++ {
		var some []string
		for i, node := range nodes {
			if mask&(1<<i) != 0 {
				some = append(some, node)
			}
		}
		key := strings.Join(some, ",") // nodes are sorted
		if seen[key] || len(some) < limits.min || best != nil && len(some) > len(best) {
			continue
		}
		seen[key] = true
		f, err := forecast(some)
		if err != nil || f.Fallback || f.Rate < limits.settled {
			continue
		}
		if best == nil || len(some) < len(best) || f.Rate > rate {
			best, rate = some, f.Rate
		}
	}
	return best, rate
}

func nodeGPUModel(node string, fit kube.WorkerFit, reports map[string]nodeReport) string {
	for _, h := range fit.Hosts {
		if h.Node == node && h.GPUProduct != "" {
			return h.GPUProduct
		}
	}
	if r, ok := reports[node]; ok && r.GPUModel != "" {
		return r.GPUModel
	}
	return ""
}
