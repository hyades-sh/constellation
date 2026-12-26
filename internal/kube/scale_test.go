package kube

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestChooseNodes(t *testing.T) {
	hosts := []HostFit{{Node: "a", Room: 2}, {Node: "b", Room: 2}, {Node: "c", Reason: "node is cordoned"}}
	for _, tc := range []struct {
		name           string
		n              int
		target, placed string
		want           string
	}{
		{"the planned node", 1, "a,b", "a", "b"},
		{"a planned node twice", 2, "a,b,b", "a", "b,b"},
		{"planned nodes first, then the emptiest", 2, "a,b", "a", "b,a"},
		{"no plan", 3, "", "", "a,b,a"},
		{"planned node takes no pods", 1, "a,c", "a", "b"},
		{"no room left", 6, "", "", "a,b,a,b"},
	} {
		split := func(s string) []string { return strings.FieldsFunc(s, func(r rune) bool { return r == ',' }) }
		if got := strings.Join(chooseNodes(tc.n, split(tc.target), split(tc.placed), hosts), ","); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestSurplus(t *testing.T) {
	var pods []corev1.Pod
	for name, node := range map[string]string{"1": "a", "2": "b", "3": "b", "4": ""} {
		p := testPod(node, "1", "1Gi")
		p.Name = name
		pods = append(pods, p)
	}
	got := map[string]int{}
	for _, p := range surplus(pods, []string{"a", "b"}) {
		got[p.Spec.NodeName]++
	}
	if len(got) != 2 || got["b"] != 1 || got[""] != 1 {
		t.Fatal(got)
	}
}

func TestPlanScaleDown(t *testing.T) {
	pod := func(name, node string) corev1.Pod {
		p := testPod(node, "1", "1Gi")
		p.Name = name
		return p
	}
	pods := []corev1.Pod{pod("w-a", "n1"), pod("w-b", "n2"), pod("w-c", "n2")}
	names := func(list []corev1.Pod) string {
		var out []string
		for _, p := range list {
			out = append(out, p.Name)
		}
		return strings.Join(out, ",")
	}

	// Idle queue: scales straight to target respecting keep.
	next, rem, prot := planScaleDown(pods, 1, []string{"n1"}, 0, nil)
	if next != 1 || names(rem) != "w-b,w-c" || len(prot) != 0 {
		t.Fatalf("idle: next=%d rem=%s prot=%s", next, names(rem), names(prot))
	}

	// One busy pod on n2, two idle pods: scales 3 -> 1, protects w-b, removes w-a and w-c.
	next, rem, prot = planScaleDown(pods, 1, []string{"n2"}, 1, map[string]int64{"w-b": 1})
	if next != 1 || names(rem) != "w-a,w-c" || names(prot) != "w-b" {
		t.Fatalf("one busy: next=%d rem=%s prot=%s", next, names(rem), names(prot))
	}

	// Two busy pods when target is 1: caps scale-down at 2 and removes only the idle pod.
	next, rem, prot = planScaleDown(pods, 1, nil, 3, map[string]int64{"w-a": 1, "w-b": 2})
	if next != 2 || names(rem) != "w-c" || names(prot) != "w-a,w-b" {
		t.Fatalf("two busy: next=%d rem=%s prot=%s", next, names(rem), names(prot))
	}

	// Router-only pending messages do not count as busy workers.
	next, rem, prot = planScaleDown(pods, 1, []string{"n1"}, 5, map[string]int64{"constellation-router:b:7443": 5})
	if next != 1 || names(rem) != "w-b,w-c" || len(prot) != 0 {
		t.Fatalf("router pending: next=%d rem=%s prot=%s", next, names(rem), names(prot))
	}

	// Unattributed in-flight work (e.g. RabbitMQ or non-pod consumer names): defer scale-down.
	next, rem, prot = planScaleDown(pods, 1, nil, 1, nil)
	if next != 3 || len(rem) != 0 || len(prot) != 0 {
		t.Fatalf("unattributed nil: next=%d rem=%s prot=%s", next, names(rem), names(prot))
	}
	next, rem, prot = planScaleDown(pods, 1, nil, 2, map[string]int64{"w-a": 1, "custom-worker": 1})
	if next != 3 || len(rem) != 0 || len(prot) != 0 {
		t.Fatalf("partially unattributed: next=%d rem=%s prot=%s", next, names(rem), names(prot))
	}
}
