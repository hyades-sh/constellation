package arches

import "math"

// Experts by name.
const (
	ExpertPPO  = "ppo"
	ExpertTree = "tree"
)

var experts = []string{ExpertPPO, ExpertTree}

// ppoLogits runs the PPO actor in float32, like PyTorch: tanh layers, then the action logits.
func (b *Bundle) ppoLogits(obs [nFeatures]float32) []float32 {
	x := obs[:]
	for _, l := range b.PPO.Layers {
		y := make([]float32, len(l.Weight))
		for i, row := range l.Weight {
			s := l.Bias[i]
			for j, w := range row {
				s += w * x[j]
			}
			if l.Activation == "tanh" {
				s = float32(math.Tanh(float64(s)))
			}
			y[i] = s
		}
		x = y
	}
	return x
}

// ppoPropose: the logits are split into pod and batch choices; each takes its argmax
// (deterministic action of a MultiDiscrete policy). Returns (pods index, batch index).
func (b *Bundle) ppoPropose(obs [nFeatures]float32) (int, int) {
	logits := b.ppoLogits(obs)
	n := b.PPO.ActionDims[0]
	return argmax(logits[:n]), argmax(logits[n:])
}

// treePropose walks the decision tree. Like scikit-learn, it compares the float32 input with the
// float64 threshold. The joint action is pods index * len(BatchSizes) + batch index.
func (b *Bundle) treePropose(obs [nFeatures]float32) (int, int) {
	t := &b.Tree
	node := 0
	for t.Left[node] != -1 {
		if float64(obs[t.Columns[t.Feature[node]]]) <= t.Threshold[node] {
			node = t.Left[node]
		} else {
			node = t.Right[node]
		}
	}
	a := t.NodeAction[node]
	return a / len(BatchSizes), a % len(BatchSizes)
}

// argmax returns the first index of the largest value.
func argmax[T float32 | float64](v []T) int {
	best := 0
	for i := range v {
		if v[i] > v[best] {
			best = i
		}
	}
	return best
}
