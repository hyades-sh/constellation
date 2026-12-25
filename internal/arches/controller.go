package arches

import (
	"fmt"
	"math/rand/v2"

	"github.com/kemalcanbora/constellation/internal/capacity"
)

// Metrics are measured over the last control interval.
type Metrics struct {
	Redis *capacity.Window // optional CPU accounting for this interval
	// Saturated is true only if work stayed available and the same ready pods
	// and batch served the entire interval without restarts.
	Saturated     bool
	IncomingMsgS  float64  // messages appended to the queue per second
	CompletedMsgS float64  // messages acknowledged per second (5 s window for ARCHES)
	CapacityMsgS  *float64 // optional interval-based capacity estimate (0 while unknown); nil falls back to CompletedMsgS
	Backlog       float64  // messages in the queue not yet acknowledged
	OldestAgeMS   float64  // age of the oldest waiting message
	ReadyPods     int      // ready consumer replicas
	DesiredPods   int      // replica count currently requested
	BatchSize     int      // read batch size in use (one of BatchSizes)
	LateFraction  *float64 // share of messages completed later than the SLO; needed by the learned policy
}

// Decision: Pods and BatchSize are what to apply; the rest explains the decision.
type Decision struct {
	Pods         int
	BatchSize    int
	BatchIndex   int
	Expert       string // ExpertPPO or ExpertTree
	Context      string // ContextStable, ContextChanging or ContextQueue
	ProposedPods int    // replica count the expert proposed
	FloorPods    int    // replica count the capacity floor requires
	FloorRaised  bool   // the floor raised the proposal
	Reason       string // learned policy: explore, exploit or stay
}

// Policy names.
const (
	PolicyLearned = "learned" // ARCHES
	PolicyFixed   = "fixed"   // ARCHES-Fixed
)

// Options of the controller; zero values mean the defaults of the paper.
type Options struct {
	FixedBatch   int                      // constrain the capacity floor to a fixed consumer batch
	Profiles     map[int]capacity.Profile // optional worker placement by batch size
	Policy       string                   // PolicyLearned (default) or PolicyFixed
	StepSeconds  float64                  // control interval, default 5
	SLOMS        float64                  // latency target, default 2000 (learned policy)
	Margin       float64                  // capacity floor headroom, default 0.1
	DrainSeconds float64                  // capacity floor: backlog drained in this time, default 60
	StableCV     float64                  // default 0.1
	QueueBacklog float64                  // default 1000
	Rand         Rand                     // learned policy; default math/rand/v2
}

// Arches decides once per control interval. Not safe for concurrent use.
type Arches struct {
	online   *onlineCapacity
	bundle   *Bundle
	capacity Capacity
	opts     Options
	policy   selectionPolicy
	contexts *contextClassifier
	peaks    *peakTracker
	previous *Decision
}

// New returns a controller for this app and cluster. Capacity{} enables online learning.
func New(b *Bundle, c Capacity, opts Options) (*Arches, error) {
	if c.Table == nil {
		return NewOnline(b, opts)
	}
	return newController(b, c, opts)
}
func newController(b *Bundle, c Capacity, opts Options) (*Arches, error) {
	if err := c.check(b.MaxPods); err != nil {
		return nil, err
	}
	def := func(v *float64, d float64) {
		if *v == 0 {
			*v = d
		}
	}
	def(&opts.StepSeconds, 5)
	def(&opts.SLOMS, 2000)
	def(&opts.Margin, 0.1)
	def(&opts.DrainSeconds, 60)
	def(&opts.StableCV, 0.1)
	def(&opts.QueueBacklog, 1000)
	if opts.Policy == "" {
		opts.Policy = PolicyLearned
	}
	a := &Arches{bundle: b, capacity: c, opts: opts,
		contexts: newContextClassifier(opts.StepSeconds, opts.StableCV, opts.QueueBacklog),
		peaks:    newPeakTracker(opts.StepSeconds)}
	switch opts.Policy {
	case PolicyFixed:
		a.policy = fixedPolicy{}
	case PolicyLearned:
		if opts.Rand == nil {
			opts.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
		}
		a.policy = newLearnedPolicy(b.MaxPods, opts.SLOMS, opts.Rand)
	default:
		return nil, fmt.Errorf("unknown policy %q; use %q or %q", opts.Policy, PolicyLearned, PolicyFixed)
	}
	return a, nil
}

// Decide makes the decision of one step from the metrics of the last interval.
func (a *Arches) Decide(m Metrics) (Decision, error) {
	if a.previous != nil {
		if err := a.policy.feedback(m, a.previous); err != nil {
			return Decision{}, err
		}
	}
	peak1m, peak5m := a.peaks.update(m.IncomingMsgS)
	context := a.contexts.update(m.IncomingMsgS, m.Backlog)
	expert, reason := a.policy.choose(context, m)

	obs := observation(m, peak1m, peak5m, a.bundle.MaxPods)
	var podsIndex, batchIndex int
	if expert == ExpertPPO {
		podsIndex, batchIndex = a.bundle.ppoPropose(obs)
	} else {
		podsIndex, batchIndex = a.bundle.treePropose(obs)
	}
	if a.opts.FixedBatch != 0 {
		for i, v := range BatchSizes {
			if v == a.opts.FixedBatch {
				batchIndex = i
				break
			}
		}
	}
	b := a.bundle
	proposed := min(max(podsIndex+b.MinPods, b.MinPods), b.MaxPods)
	var floor int
	if a.online != nil {
		floor = a.onlineFloor(m, batchIndex)
	} else {
		floor = a.floor(m.IncomingMsgS, m.Backlog, batchIndex)
	}
	pods := max(proposed, floor)
	d := Decision{Pods: pods, BatchSize: BatchSizes[batchIndex], BatchIndex: batchIndex, Expert: expert,
		Context: context, ProposedPods: proposed, FloorPods: floor, FloorRaised: pods > proposed, Reason: reason}
	a.previous = &d
	return d, nil
}

// RequiredRate is the throughput the capacity floor asks for, in messages/s: the incoming rate plus
// the margin, and the backlog drained within DrainSeconds.
func (a *Arches) RequiredRate(m Metrics) float64 { return a.need(m.IncomingMsgS, m.Backlog) }

func (a *Arches) need(incoming, backlog float64) float64 {
	return (1+a.opts.Margin)*incoming + backlog/a.opts.DrainSeconds
}

// floor is the capacity floor S1: the fewest replicas N with C(B, N) ≥ (1 + margin)·incoming +
// backlog / drain seconds; MaxPods if none is enough. Unusable cells (0) are never enough.
func (a *Arches) floor(incoming, backlog float64, batchIndex int) int {
	need := a.need(incoming, backlog)
	row := a.capacity.Table[batchIndex]
	for n := a.bundle.MinPods; n <= a.bundle.MaxPods; n++ {
		if row[n] >= need {
			return n
		}
	}
	return a.bundle.MaxPods
}

// State returns what the learned policy has learned (nil for the fixed rule).
func (a *Arches) State() *PolicyState {
	if p, ok := a.policy.(*learnedPolicy); ok {
		s := p.state()
		return &s
	}
	return nil
}

// LoadState restores State, e.g. after a restart.
func (a *Arches) LoadState(s PolicyState) error {
	p, ok := a.policy.(*learnedPolicy)
	if !ok {
		return fmt.Errorf("the %s policy has no state", a.opts.Policy)
	}
	return p.loadState(s)
}
