package arches

import "slices"

// Checkpoint contains only confirmed rates. Partial windows and policy history expire on restart.
type Checkpoint struct {
	Table [][]float64 `json:"table"`
	Scope string      `json:"scope"`
	Quota float64     `json:"quota"`
}

func cloneTable(t [][]float64) [][]float64 {
	out := slices.Clone(t)
	for i := range out {
		out[i] = slices.Clone(out[i])
	}
	return out
}

func (a *Arches) Checkpoint() Checkpoint {
	return Checkpoint{cloneTable(a.capacity.Table), a.online.scope, a.online.quota}
}

// Restore initializes a fresh online controller.
func (a *Arches) Restore(c Checkpoint) error {
	if err := (Capacity{Table: c.Table}).checkSize(len(a.batches), a.maxPods); err != nil {
		return err
	}
	a.capacity.Table = cloneTable(c.Table)
	a.online.scope, a.online.quota = c.Scope, c.Quota
	return nil
}
