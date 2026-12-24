package capacity

import "testing"

func TestDurationFit(t *testing.T) {
	m, err := FitDuration([]DurationSample{{1, 110}, {2, 120}, {3, 130}})
	if err != nil || m.MSPerSecond != 10 || m.FixedMS != 100 {
		t.Fatal(m, err)
	}
	if got, err := m.PredictMS(4); err != nil || got != 140 {
		t.Fatal(got, err)
	}
	if _, err := m.PredictMS(-1); err == nil {
		t.Fatal("negative duration")
	}
	for _, bad := range [][]DurationSample{nil, {{1, 110}, {1, 120}}, {{1, 110}, {2, 95}}, {{1, 0}, {2, 120}}} {
		if _, err := FitDuration(bad); err == nil {
			t.Fatal(bad)
		}
	}
}
