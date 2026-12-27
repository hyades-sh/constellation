package kube

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func list(cpu, memory string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)}
}

func testNode(name string, change func(*corev1.Node)) corev1.Node {
	n := corev1.Node{}
	n.Name = name
	n.Labels = map[string]string{"disk": "ssd"}
	n.Status.Allocatable = list("2", "4Gi")
	n.Status.Allocatable[corev1.ResourcePods] = resource.MustParse("10")
	n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	if change != nil {
		change(&n)
	}
	return n
}

func testPod(node, cpu, memory string) corev1.Pod {
	p := corev1.Pod{}
	p.Spec.NodeName = node
	p.Spec.Containers = []corev1.Container{{Resources: corev1.ResourceRequirements{Requests: list(cpu, memory)}}}
	return p
}

func TestWorkerFit(t *testing.T) {
	gpu := corev1.Taint{Key: "gpu", Value: "yes", Effect: corev1.TaintEffectNoSchedule}
	nodes := []corev1.Node{
		testNode("free", nil),
		testNode("busy", nil),
		testNode("full-memory", nil),
		testNode("not-ready", func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse }),
		testNode("cordoned", func(n *corev1.Node) { n.Spec.Unschedulable = true }),
		testNode("hdd", func(n *corev1.Node) { n.Labels["disk"] = "hdd" }),
		testNode("tainted", func(n *corev1.Node) { n.Spec.Taints = []corev1.Taint{gpu} }),
		testNode("pod-limit", func(n *corev1.Node) { n.Status.Allocatable[corev1.ResourcePods] = resource.MustParse("0") }),
	}
	pods := []corev1.Pod{testPod("free", "1", "1Gi"), testPod("busy", "1500m", "1Gi"), testPod("full-memory", "100m", "3900Mi")}
	spec := testPod("", "1", "512Mi").Spec
	spec.NodeSelector = map[string]string{"disk": "ssd"}

	want := map[string]string{"free": "", "busy": "CPU: needs 1000m, 500m free", "full-memory": "memory: needs 512Mi, 196Mi free",
		"not-ready": "node is not ready", "cordoned": "node is cordoned", "hdd": "nodeSelector does not match",
		"tainted": "taint not tolerated: gpu=yes:NoSchedule", "pod-limit": "pod limit reached (0)"}
	check := func() {
		t.Helper()
		got := workerFit(&spec, nodes, pods)
		if len(got.Hosts) != len(want) || len(got.Unverified) != 0 {
			t.Fatalf("%+v", got)
		}
		for _, h := range got.Hosts {
			if h.Reason != want[h.Node] || (h.Reason == "") != (h.Room > 0) {
				t.Errorf("%s: %q room %d, want %q", h.Node, h.Reason, h.Room, want[h.Node])
			}
		}
	}
	check()

	spec.Tolerations = []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpEqual, Value: "no"}}
	check()
	want["tainted"] = ""
	spec.Tolerations = []corev1.Toleration{{Key: "gpu", Value: "yes", Effect: corev1.TaintEffectNoSchedule}}
	check()
	spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	check()
}

func TestUnverifiedConstraints(t *testing.T) {
	spec := testPod("", "1", "1Gi").Spec
	spec.Affinity = &corev1.Affinity{
		NodeAffinity:    &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{}}},
		PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{}}},
	}
	spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{WhenUnsatisfiable: corev1.DoNotSchedule}}
	spec.Volumes = []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{}}}}
	spec.Containers[0].Resources.Requests["example.com/fpga"] = resource.MustParse("1")
	got := strings.Join(unverified(&spec), "; ")
	if got != "required pod anti-affinity; topology spread; volume placement; resources other than CPU, memory and nvidia.com/gpu" {
		t.Fatal(got)
	}
}

func TestWorkerFitRequiredNodeAffinity(t *testing.T) {
	nodes := []corev1.Node{
		testNode("agx12", func(n *corev1.Node) { n.Labels["kubernetes.io/hostname"] = "agx12"; n.Labels["gpu-gen"] = "6" }),
		testNode("agx13", func(n *corev1.Node) { n.Labels["kubernetes.io/hostname"] = "agx13"; n.Labels["gpu-gen"] = "5" }),
		testNode("agx15", func(n *corev1.Node) { n.Labels["kubernetes.io/hostname"] = "agx15"; n.Labels["gpu-gen"] = "5" }),
	}
	spec := testPod("", "500m", "512Mi").Spec
	spec.Affinity = &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: "kubernetes.io/hostname", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"agx12"}},
						{Key: "gpu-gen", Operator: corev1.NodeSelectorOpLt, Values: []string{"6"}},
					},
				}},
			},
		},
	}
	got := workerFit(&spec, nodes, nil)
	if len(got.Unverified) != 0 {
		t.Fatalf("expected 0 unverified rules, got %v", got.Unverified)
	}
	reasons := map[string]string{}
	for _, h := range got.Hosts {
		reasons[h.Node] = h.Reason
	}
	if reasons["agx12"] != "nodeAffinity does not match" || reasons["agx13"] != "" || reasons["agx15"] != "" {
		t.Fatalf("unexpected affinity results: %+v", reasons)
	}
}
