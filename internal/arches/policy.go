package arches

import (
	"fmt"
	"math"
	"strings"
)

// Rand is the randomness the learned selector needs. Production uses math/rand/v2; tests replay the
// draws the Python package made.
type Rand interface {
	Float64() float64 // in [0, 1)
	IntN(n int) int   // in [0, n)
}

// selectionPolicy picks the expert for a step. feedback is called once per step, before choose,
// with the metrics that show the effect of the previous decision.
type selectionPolicy interface {
	choose(context string, m Metrics) (expert, reason string)
	feedback(m Metrics, previous *Decision) error
}

// fixedPolicy is ARCHES-Fixed: queue and changing → PPO, stable → tree.
type fixedPolicy struct{}

func (fixedPolicy) choose(context string, _ Metrics) (string, string) {
	if context == ContextStable {
		return ExpertTree, ""
	}
	return ExpertPPO, ""
}

func (fixedPolicy) feedback(Metrics, *Decision) error { return nil }

// learnedPolicy is ARCHES (policies/learned.py): a contextual bandit over the two experts with the
// correction-aware credit. Per context and expert it keeps a running mean of the step reward and
// picks the best expert, exploring with probability epsMax·exp(−backlog/1000)/√n, n = 1 + decisions
// made so far in that context. The other expert is chosen only for a gain above switchMargin. If the
// floor raised the expert's proposal, the expert is charged wShield·|pods − proposed|/maxPods.
type learnedPolicy struct {
	maxPods                       int
	sloMS                         float64
	epsMax, switchMargin, wShield float64
	rng                           Rand

	value map[string]float64 // key "context/expert"
	count map[string]int
	// current is the expert used at the last step; prev* describe the last decision
	current                 string
	prevContext, prevExpert string
	prevDesired             int
	hasPrev                 bool
}

func newLearnedPolicy(maxPods int, sloMS float64, rng Rand) *learnedPolicy {
	p := &learnedPolicy{maxPods: maxPods, sloMS: sloMS, epsMax: 0.1, switchMargin: 0.05, wShield: 1.0,
		rng: rng, value: map[string]float64{}, count: map[string]int{}}
	for _, c := range contexts {
		for _, e := range experts {
			p.value[c+"/"+e], p.count[c+"/"+e] = 0, 0
		}
	}
	return p
}

func (p *learnedPolicy) choose(context string, m Metrics) (string, string) {
	n := 1
	for _, e := range experts {
		n += p.count[context+"/"+e]
	}
	eps := p.epsMax * math.Exp(-m.Backlog/1000.0) / math.Sqrt(float64(n))
	var untried []int
	for i, e := range experts {
		if p.count[context+"/"+e] == 0 {
			untried = append(untried, i)
		}
	}
	var expert, reason string
	// as in Python, no random number is drawn when an expert is untried
	if len(untried) > 0 || p.rng.Float64() < eps {
		var i int
		if len(untried) > 0 {
			i = untried[p.rng.IntN(len(untried))]
		} else {
			i = p.rng.IntN(len(experts))
		}
		expert, reason = experts[i], "explore"
	} else {
		values := make([]float64, len(experts))
		for i, e := range experts {
			values[i] = p.value[context+"/"+e]
		}
		best := experts[argmax(values)]
		if p.current != "" && best != p.current &&
			p.value[context+"/"+best] < p.value[context+"/"+p.current]+p.switchMargin {
			expert, reason = p.current, "stay"
		} else {
			expert, reason = best, "exploit"
		}
	}
	p.prevContext, p.prevExpert, p.hasPrev = context, expert, true
	p.current = expert
	p.prevDesired = m.DesiredPods
	return expert, reason
}

func (p *learnedPolicy) feedback(m Metrics, d *Decision) error {
	if !p.hasPrev {
		return nil
	}
	if m.LateFraction == nil {
		return fmt.Errorf("the learned policy needs LateFraction in the metrics")
	}
	changed := 0
	if d.Pods != p.prevDesired {
		changed = 1
	}
	reward := stepReward(m, changed, p.sloMS, p.maxPods)
	penalty := p.wShield * math.Abs(float64(d.ProposedPods-d.Pods)) / float64(p.maxPods)
	key := p.prevContext + "/" + p.prevExpert
	p.count[key]++
	p.value[key] += (reward - penalty - p.value[key]) / float64(p.count[key])
	return nil
}

// stepReward is the PPO training reward (reward.py), higher is better:
// −(SLO term + 0.5·desired/maxPods + 0.2·changed), SLO term = late share + 1 if a waiting message
// is older than the SLO + log(1 + backlog/1000).
func stepReward(m Metrics, changed int, sloMS float64, maxPods int) float64 {
	slo := *m.LateFraction + math.Log1p(m.Backlog/1000.0)
	if m.OldestAgeMS > sloMS {
		slo++
	}
	return -(1.0*slo + 0.5*float64(m.DesiredPods)/float64(maxPods) + 0.2*float64(changed))
}

// PolicyState is what the learned selector has learned, in the same JSON as the Python package
// (state()/load_state()), so it can be saved across restarts and moved between the two.
type PolicyState struct {
	Value   map[string]float64 `json:"value"`
	Count   map[string]int     `json:"count"`
	Current *string            `json:"current"`
}

func (p *learnedPolicy) state() PolicyState {
	s := PolicyState{Value: map[string]float64{}, Count: map[string]int{}}
	for k, v := range p.value {
		s.Value[k] = v
	}
	for k, v := range p.count {
		s.Count[k] = v
	}
	if p.current != "" {
		c := p.current
		s.Current = &c
	}
	return s
}

func (p *learnedPolicy) loadState(s PolicyState) error {
	for k, v := range s.Value {
		if _, ok := p.value[k]; !ok || !validKey(k) {
			return fmt.Errorf("unknown key %q in the policy state", k)
		}
		p.value[k] = v
	}
	for k, v := range s.Count {
		if _, ok := p.count[k]; !ok {
			return fmt.Errorf("unknown key %q in the policy state", k)
		}
		p.count[k] = v
	}
	p.current = ""
	if s.Current != nil {
		if *s.Current != ExpertPPO && *s.Current != ExpertTree {
			return fmt.Errorf("unknown expert %q in the policy state", *s.Current)
		}
		p.current = *s.Current
	}
	return nil
}

func validKey(k string) bool { return strings.Count(k, "/") == 1 }
