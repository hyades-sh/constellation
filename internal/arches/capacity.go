package arches

import (
	"fmt"
	"math"
)

// Capacity is the measured capacity of one app on one cluster: messages/s per batch size and pod
// count. Table[batch index][pods]; column 0 (no pods) is 0. A cell is 0 when it is not usable:
// not measured, the pods did not fit, or they were OOMKilled.
type Capacity struct {
	Table [][]float64
}

func (c Capacity) check(maxPods int) error {
	return c.checkSize(len(BatchSizes), maxPods)
}

func (c Capacity) checkSize(rows, maxPods int) error {
	if len(c.Table) != rows {
		return fmt.Errorf("capacity table has %d rows, expected %d", len(c.Table), rows)
	}
	for i, row := range c.Table {
		if len(row) != maxPods+1 {
			return fmt.Errorf("capacity row %d has %d columns, expected %d", i, len(row), maxPods+1)
		}
		for _, v := range row {
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
				return fmt.Errorf("capacity row %d has a negative or invalid value", i)
			}
		}
	}
	return nil
}
