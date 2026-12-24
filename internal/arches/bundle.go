// Package arches is the decision part of ARCHES in Go: every control step it picks the replica
// count and read batch size of a queue consumer group from two frozen experts (a PPO policy and a
// decision tree), chosen per load context, and raises the replica count to the capacity floor.
//
// The capacity table belongs to one app on one cluster and is measured there (capacity.go); the
// bundle holds only the models. The models are trained in Python (meridiana/packages/arches) and exported to one JSON file by
// tools/model/arches_export/export.py; this package only loads and runs them. The Python package is the
// reference: the tests replay its decisions, recorded in testdata/ (21 Dec 2026).
package arches

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
)

// BatchSizes the experts were trained with (features.BATCH_SIZES in Python).
var BatchSizes = []int{1, 5, 10, 20}

const (
	bundleFormat   = 2 // 2: no capacity table in the bundle
	featureVersion = 1
	nFeatures      = 9
)

// Bundle is an exported model bundle: the two experts.
type Bundle struct {
	Format         int    `json:"format"`
	FeatureVersion int    `json:"feature_version"`
	BatchSizes     []int  `json:"batch_sizes"`
	MinPods        int    `json:"min_pods"`
	MaxPods        int    `json:"max_pods"`
	Description    string `json:"description"`
	PPO            struct {
		Layers []struct {
			Weight     [][]float32 `json:"weight"` // [out][in]
			Bias       []float32   `json:"bias"`
			Activation string      `json:"activation"` // "tanh" or "none"
		} `json:"layers"`
		ActionDims []int `json:"action_dims"` // [pod choices, batch choices]
	} `json:"ppo"`
	Tree struct {
		Columns    []int     `json:"columns"` // features the tree reads, in its input order
		Left       []int     `json:"left"`    // -1 at a leaf
		Right      []int     `json:"right"`
		Feature    []int     `json:"feature"` // index into Columns
		Threshold  []float64 `json:"threshold"`
		NodeAction []int     `json:"node_action"` // joint action predicted at the node
	} `json:"tree"`
}

// LoadBundle reads and checks a bundle exported by tools/model/arches_export/export.py.
func LoadBundle(path string) (*Bundle, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var b Bundle
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if err := b.check(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &b, nil
}

func (b *Bundle) check() error {
	switch {
	case b.Format != bundleFormat:
		return fmt.Errorf("bundle format %d, expected %d", b.Format, bundleFormat)
	case b.FeatureVersion != featureVersion:
		return fmt.Errorf("experts trained with feature version %d, this code computes version %d", b.FeatureVersion, featureVersion)
	case !slices.Equal(b.BatchSizes, BatchSizes):
		return fmt.Errorf("batch sizes %v, this code uses %v", b.BatchSizes, BatchSizes)
	case b.MinPods < 1 || b.MaxPods < b.MinPods:
		return fmt.Errorf("pod limits %d..%d", b.MinPods, b.MaxPods)
	}
	dims := b.PPO.ActionDims
	if len(dims) != 2 || dims[0] != b.MaxPods-b.MinPods+1 || dims[1] != len(BatchSizes) {
		return fmt.Errorf("PPO action dims %v do not match pods %d..%d and %d batch sizes", dims, b.MinPods, b.MaxPods, len(BatchSizes))
	}
	in := nFeatures
	for i, l := range b.PPO.Layers {
		if len(l.Weight) == 0 || len(l.Bias) != len(l.Weight) || (l.Activation != "tanh" && l.Activation != "none") {
			return fmt.Errorf("PPO layer %d is malformed", i)
		}
		for _, row := range l.Weight {
			if len(row) != in {
				return fmt.Errorf("PPO layer %d expects %d inputs, got rows of %d", i, in, len(row))
			}
		}
		in = len(l.Weight)
	}
	if len(b.PPO.Layers) == 0 || in != dims[0]+dims[1] {
		return fmt.Errorf("PPO has %d outputs, expected %d", in, dims[0]+dims[1])
	}
	t := b.Tree
	n := len(t.Left)
	if n == 0 || len(t.Right) != n || len(t.Feature) != n || len(t.Threshold) != n || len(t.NodeAction) != n {
		return fmt.Errorf("tree arrays have different lengths")
	}
	for _, c := range t.Columns {
		if c < 0 || c >= nFeatures {
			return fmt.Errorf("tree reads feature %d of %d", c, nFeatures)
		}
	}
	for i := 0; i < n; i++ {
		if t.Left[i] == -1 {
			if t.NodeAction[i] < 0 || t.NodeAction[i] >= dims[0]*dims[1] {
				return fmt.Errorf("tree leaf %d predicts action %d", i, t.NodeAction[i])
			}
			continue
		}
		if t.Left[i] <= i || t.Left[i] >= n || t.Right[i] <= i || t.Right[i] >= n ||
			t.Feature[i] < 0 || t.Feature[i] >= len(t.Columns) {
			return fmt.Errorf("tree node %d is malformed", i)
		}
	}
	return nil
}
