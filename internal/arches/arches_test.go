package arches

// Parity with the Python package (meridiana/packages/arches v0.3.0). The files in testdata/ hold
// its decisions on the same bundle (bundles/seed1), recorded on 21 Dec 2026, and the capacity table
// those runs used (meridiana capacity.json + capacity_high.json, merged).

import (
	"compress/gzip"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
)

const bundlePath = "../../bundles/seed1/bundle.json"

func loadGolden(t *testing.T, name string, v any) {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewDecoder(z).Decode(v); err != nil {
		t.Fatal(err)
	}
}

func loadBundle(t *testing.T) *Bundle {
	t.Helper()
	b, err := LoadBundle(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type expertCase struct {
	Obs        []float32 `json:"obs"`
	PPOLogits  []float64 `json:"ppo_logits"`
	PPOAction  [2]int    `json:"ppo_action"`
	TreeAction [2]int    `json:"tree_action"`
}

// TestExperts: PPO logits and actions, and tree actions, on every observation of the recorded runs
// plus random ones.
func TestExperts(t *testing.T) {
	b := loadBundle(t)
	var cases []expertCase
	loadGolden(t, "experts.json.gz", &cases)
	worst, ppoMiss, treeMiss := 0.0, 0, 0
	for i, c := range cases {
		var obs [nFeatures]float32
		copy(obs[:], c.Obs)
		logits := b.ppoLogits(obs)
		for j, l := range logits {
			worst = math.Max(worst, math.Abs(float64(l)-c.PPOLogits[j]))
		}
		if p, bt := b.ppoPropose(obs); [2]int{p, bt} != c.PPOAction {
			ppoMiss++
			t.Errorf("case %d: PPO action %v, Python %v", i, [2]int{p, bt}, c.PPOAction)
		}
		if p, bt := b.treePropose(obs); [2]int{p, bt} != c.TreeAction {
			treeMiss++
			t.Errorf("case %d: tree action %v, Python %v", i, [2]int{p, bt}, c.TreeAction)
		}
	}
	t.Logf("%d observations; largest PPO logit difference %.2e; action mismatches: PPO %d, tree %d",
		len(cases), worst, ppoMiss, treeMiss)
	if worst > 1e-4 {
		t.Errorf("PPO logits differ by up to %.2e", worst)
	}
}

type goldenStep struct {
	Metrics struct {
		IncomingMsgS  float64 `json:"incoming_msg_s"`
		CompletedMsgS float64 `json:"completed_msg_s"`
		Backlog       float64 `json:"backlog"`
		OldestAgeMS   float64 `json:"oldest_age_ms"`
		ReadyPods     int     `json:"ready_pods"`
		DesiredPods   int     `json:"desired_pods"`
		BatchSize     int     `json:"batch_size"`
		LateFraction  float64 `json:"late_fraction"`
	} `json:"metrics"`
	Decision struct {
		Pods         int    `json:"pods"`
		BatchSize    int    `json:"batch_size"`
		BatchIndex   int    `json:"batch_index"`
		Expert       string `json:"expert"`
		Context      string `json:"context"`
		ProposedPods int    `json:"proposed_pods"`
		FloorPods    int    `json:"floor_pods"`
		FloorRaised  bool   `json:"floor_raised"`
		Reason       string `json:"reason"`
	} `json:"decision"`
	Draws []draw `json:"draws"`
}

type draw struct {
	Op string  `json:"op"` // "float" or "int"
	N  int     `json:"n"`
	V  float64 `json:"v"`
}

type goldenRun struct {
	Name       string       `json:"name"`
	Steps      []goldenStep `json:"steps"`
	FinalState *PolicyState `json:"final_state"`
}

// replayRand hands out the random numbers Python drew, and fails on any other call.
type replayRand struct {
	t     *testing.T
	draws []draw
}

func (r *replayRand) next(op string, n int) float64 {
	r.t.Helper()
	if len(r.draws) == 0 {
		r.t.Fatalf("Go drew a random %s that Python did not", op)
	}
	d := r.draws[0]
	r.draws = r.draws[1:]
	if d.Op != op || (op == "int" && d.N != n) {
		r.t.Fatalf("Go drew %s(%d), Python drew %s(%d)", op, n, d.Op, d.N)
	}
	return d.V
}

func (r *replayRand) Float64() float64 { return r.next("float", 0) }
func (r *replayRand) IntN(n int) int   { return int(r.next("int", n)) }

func replay(t *testing.T, policy, file string) {
	b := loadBundle(t)
	var inputs Capacity
	loadGolden(t, "replay_inputs.json.gz", &inputs)
	var runs []goldenRun
	loadGolden(t, file, &runs)
	for _, run := range runs {
		t.Run(run.Name, func(t *testing.T) {
			rr := &replayRand{t: t}
			a, err := New(b, inputs, Options{Policy: policy, Rand: rr})
			if err != nil {
				t.Fatal(err)
			}
			for k, s := range run.Steps {
				rr.draws = s.Draws
				late := s.Metrics.LateFraction
				got, err := a.Decide(Metrics{IncomingMsgS: s.Metrics.IncomingMsgS, CompletedMsgS: s.Metrics.CompletedMsgS,
					Backlog: s.Metrics.Backlog, OldestAgeMS: s.Metrics.OldestAgeMS, ReadyPods: s.Metrics.ReadyPods,
					DesiredPods: s.Metrics.DesiredPods, BatchSize: s.Metrics.BatchSize, LateFraction: &late})
				if err != nil {
					t.Fatalf("step %d: %v", k, err)
				}
				w := s.Decision
				want := Decision{Pods: w.Pods, BatchSize: w.BatchSize, BatchIndex: w.BatchIndex, Expert: w.Expert,
					Context: w.Context, ProposedPods: w.ProposedPods, FloorPods: w.FloorPods,
					FloorRaised: w.FloorRaised, Reason: w.Reason}
				if got != want {
					t.Fatalf("step %d:\n  Go     %+v\n  Python %+v", k, got, want)
				}
				if len(rr.draws) != 0 {
					t.Fatalf("step %d: Python drew %d random numbers that Go did not", k, len(rr.draws))
				}
			}
			if run.FinalState != nil {
				got := a.State()
				for k, v := range run.FinalState.Value {
					if math.Abs(got.Value[k]-v) > 1e-9 || got.Count[k] != run.FinalState.Count[k] {
						t.Errorf("state %s: Go %v (%d), Python %v (%d)", k, got.Value[k], got.Count[k], v, run.FinalState.Count[k])
					}
				}
				if *got.Current != *run.FinalState.Current {
					t.Errorf("current expert: Go %s, Python %s", *got.Current, *run.FinalState.Current)
				}
			}
		})
	}
}

// TestReplayFixed: ARCHES-Fixed on the recorded seed-1 cluster runs, every step identical.
func TestReplayFixed(t *testing.T) { replay(t, PolicyFixed, "fixed.json.gz") }

// TestReplayLearned: ARCHES (learned selector) on the recorded seed-1 runs, with Python's random
// draws, every step and the final learned values identical.
func TestReplayLearned(t *testing.T) { replay(t, PolicyLearned, "learned.json.gz") }

func TestStateRoundTrip(t *testing.T) {
	b := loadBundle(t)
	var runs []goldenRun
	loadGolden(t, "learned.json.gz", &runs)
	a, err := New(b, Capacity{}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.LoadState(*runs[0].FinalState); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(a.State())
	var back PolicyState
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if back.Count["changing/ppo"] != runs[0].FinalState.Count["changing/ppo"] || *back.Current != *runs[0].FinalState.Current {
		t.Fatalf("state changed in a round trip: %s", data)
	}
	if err := a.LoadState(PolicyState{Value: map[string]float64{"busy/ppo": 1}}); err == nil {
		t.Fatal("want an error for an unknown context")
	}
}

func TestLoadBundleRejectsBadFiles(t *testing.T) {
	b := loadBundle(t)
	bad := *b
	bad.FeatureVersion = 2
	if bad.check() == nil {
		t.Error("want an error for another feature version")
	}
	bad = *b
	bad.PPO.ActionDims = []int{7, 4}
	if bad.check() == nil {
		t.Error("want an error for PPO dims that do not match the pod limits")
	}
}

func TestNewRejectsMissingBatchSize(t *testing.T) {
	b := loadBundle(t)
	short := Capacity{Table: make([][]float64, len(BatchSizes)-1)}
	if _, err := New(b, short, Options{}); err == nil {
		t.Error("want an error for a capacity table with a missing batch size")
	}
}
