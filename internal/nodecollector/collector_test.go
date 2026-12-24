package nodecollector

import (
	"strings"
	"testing"
)

func TestCPUCounters(t *testing.T) {
	a, ok := parseCPU(strings.Fields("cpu0 10 5 5 40 10 2 3 5 10 2"))
	if !ok || a != (ticks{80, 50}) {
		t.Fatal(a)
	}
	b := ticks{100, 55}
	if value, ok := busy(a, b); !ok || value != 75 {
		t.Fatal(value, ok)
	}
	for _, pair := range [][2]ticks{{a, a}, {b, a}, {a, {90, 45}}, {a, {90, 65}}} {
		if _, ok := busy(pair[0], pair[1]); ok {
			t.Fatal(pair)
		}
	}
	for _, line := range []string{"cpu0 1 2", "cpu0 1 2 bad 3 4 5 6 7"} {
		if _, ok := parseCPU(strings.Fields(line)); ok {
			t.Fatal(line)
		}
	}
}

func TestOptionalCounters(t *testing.T) {
	if delta(nil, number("2")) != nil || delta(number("9"), number("1")) != nil || delta(number("5"), number("bad")) != nil {
		t.Fatal("missing or reset counters must not report a delta")
	}
	if v := delta(number("4"), number("4")); v == nil || *v != 0 {
		t.Fatal("measured zero should remain zero")
	}
}

func TestStats(t *testing.T) {
	var s Stats
	for _, v := range []float64{2, 0, 4} {
		s.Add(v)
	}
	if s != (Stats{Count: 3, Min: 0, Mean: 2, Max: 4}) {
		t.Fatal(s)
	}
}
