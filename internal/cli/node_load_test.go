package cli

import (
	"math"
	"testing"
)

func TestParseProcStat(t *testing.T) {
	idle1, tot1, ok1 := parseProcStat("cpu  100 0 50 850 0 0 0 0 0 0\ncpu0 50 0 25 425 0 0 0 0 0 0\n")
	idle2, tot2, ok2 := parseProcStat("cpu  160 0 70 870 0 0 0 0 0 0\n")
	if !ok1 || !ok2 {
		t.Fatalf("parseProcStat failed: %v %v", ok1, ok2)
	}
	pct := (1 - float64(idle2-idle1)/float64(tot2-tot1)) * 100
	if math.Abs(pct-80) > 0.01 {
		t.Fatalf("cpu pct = %.2f, want 80", pct)
	}
}

func TestParseMemInfo(t *testing.T) {
	raw := "MemTotal:       1000000 kB\nMemFree:         100000 kB\nMemAvailable:    250000 kB\n"
	pct, ok := parseMemInfo(raw)
	if !ok || math.Abs(pct-75) > 0.01 {
		t.Fatalf("mem pct = %.2f (ok=%v), want 75", pct, ok)
	}
}

func TestParseJetsonGPULoad(t *testing.T) {
	if pct, ok := parseJetsonGPULoad("945\n"); !ok || math.Abs(pct-94.5) > 0.01 {
		t.Fatalf("got %.2f (%v), want 94.5", pct, ok)
	}
	if pct, ok := parseJetsonGPULoad("0\n"); !ok || pct != 0 {
		t.Fatalf("got %.2f (%v), want 0", pct, ok)
	}
	if _, ok := parseJetsonGPULoad("-5"); ok {
		t.Fatal("expected negative load to fail")
	}
}

func TestParseNvidiaSMI(t *testing.T) {
	model, pct, ok := parseNvidiaSMI("NVIDIA GeForce RTX 4070, 74\n")
	if !ok || model != "NVIDIA GeForce RTX 4070" || math.Abs(pct-74) > 0.01 {
		t.Fatalf("single gpu: model=%q pct=%.2f ok=%v", model, pct, ok)
	}
	model, pct, ok = parseNvidiaSMI("NVIDIA A100-SXM4-80GB, 80\nNVIDIA A100-SXM4-80GB, 100\n")
	if !ok || model != "NVIDIA A100-SXM4-80GB" || math.Abs(pct-90) > 0.01 {
		t.Fatalf("multi gpu: model=%q pct=%.2f ok=%v", model, pct, ok)
	}
	if _, _, ok := parseNvidiaSMI("not-a-gpu-line"); ok {
		t.Fatal("expected invalid nvidia-smi output to fail")
	}
}

func TestGPUWindowRollingAverage(t *testing.T) {
	w := newGPUWindow(4)
	if got := w.Avg(); got != -1 {
		t.Fatalf("empty avg = %v, want -1", got)
	}
	w.Add(-1)
	if got := w.Avg(); got != -1 {
		t.Fatalf("after negative avg = %v, want -1", got)
	}
	w.Add(100)
	w.Add(0)
	if got := w.Avg(); math.Abs(got-50) > 1e-6 {
		t.Fatalf("2-sample avg = %v, want 50", got)
	}
	w.Add(100)
	w.Add(0)
	w.Add(100)
	w.Add(100)
	if got := w.Avg(); math.Abs(got-75) > 1e-6 {
		t.Fatalf("wrapped avg = %v, want 75", got)
	}
}
