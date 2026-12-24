package capacity

import (
	"encoding/json"
	"math"
	"os"
	"testing"
)

func TestPlacementReplay(t *testing.T) {
	raw, err := os.ReadFile("testdata/placement.json")
	if err != nil {
		t.Fatal(err)
	}
	var p PlacementProfile
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	nodes := []string{"agx12", "agx13", "agx2", "agx15", "agx12", "agx13", "agx2", "agx15"}
	// From an independent Python implementation of the recurrence.
	for i, want := range []float64{344.170188, 2784.957485, 3155.758349, 3671.765529, 4001.055388, 6233.950595, 6577.791926, 7051.980460} {
		got, err := p.Rate(nodes[:i+1])
		if err != nil || math.Abs(got-want) > 1e-6 {
			t.Fatalf("%d: got %v want %v err %v", i+1, got, want, err)
		}
	}
	if _, err := p.Rate([]string{"unknown"}); err == nil {
		t.Fatal("accepted unknown node")
	}
}
