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
