package kube

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kemalcanbora/constellation/internal/measure"
)

// HostFit says whether more pods of a Deployment could be scheduled on a node now.
type HostFit struct {
	Node       string
	Reason     string // why not even one; "" means at least one fits
	Room       int    // how many fit
	GPUProduct string // nvidia.com/gpu.product node label, if present
}

// WorkerFit covers every node. Unverified lists scheduling rules of the pod that were not
// evaluated: a node that "fits" may still be refused by the scheduler because of them.
type WorkerFit struct {
	Hosts      []HostFit // sorted by node name
	Unverified []string
	// Share is how much of the whole cluster one worker requests: CPU or memory, whichever is more.
	Share    float64
	NeedsGPU bool
}

// WorkerFit reads the Deployment's pod template and the cluster's nodes and pods. It needs
// permission to list nodes and pods cluster-wide (deploy/cluster-role.yaml).
func (c *Client) WorkerFit(ctx context.Context, ns, deployment string) (WorkerFit, error) {
	d, err := c.cs.AppsV1().Deployments(ns).Get(ctx, deployment, metav1.GetOptions{})
	if err != nil {
		return WorkerFit{}, err
	}
	nodes, pods, err := c.nodesAndPods(ctx)
	if err != nil {
		return WorkerFit{}, err
	}
	return workerFit(&d.Spec.Template.Spec, nodes, pods), nil
}

func workerFit(spec *corev1.PodSpec, nodes []corev1.Node, pods []corev1.Pod) WorkerFit {
	need := podRequests(&corev1.Pod{Spec: *spec})
	byName := make(map[string]*corev1.Node, len(nodes))
	for i := range nodes {
		byName[nodes[i].Name] = &nodes[i]
	}
	out := WorkerFit{Unverified: unverified(spec), NeedsGPU: need.GPU > 0}
	measured, _ := usage(nodes, pods)
	var total measure.Resources
	for _, m := range measured {
		total = total.Add(m.Allocatable)
		n, free := byName[m.Name], m.Free()
		reason := ""
		switch {
		case !m.Ready:
			reason = "node is not ready"
		case n.Spec.Unschedulable:
			reason = "node is cordoned"
		case spec.NodeName != "" && spec.NodeName != n.Name:
			reason = "pod is pinned to " + spec.NodeName
		case !selects(spec.NodeSelector, n.Labels):
			reason = "nodeSelector does not match"
		case !matchesNodeAffinity(spec.Affinity, n):
			reason = "nodeAffinity does not match"
		case blockingTaint(spec.Tolerations, n.Spec.Taints) != nil:
			reason = "taint not tolerated: " + blockingTaint(spec.Tolerations, n.Spec.Taints).ToString()
		case m.Pods >= m.MaxPods:
			reason = fmt.Sprintf("pod limit reached (%d)", m.MaxPods)
		case need.MilliCPU > free.MilliCPU:
			reason = fmt.Sprintf("CPU: needs %dm, %dm free", need.MilliCPU, free.MilliCPU)
		case need.Memory > free.Memory:
			reason = fmt.Sprintf("memory: needs %dMi, %dMi free", need.Memory>>20, free.Memory>>20)
		case need.GPU > free.GPU:
			reason = fmt.Sprintf("GPU: needs %d, %d free", need.GPU, free.GPU)
		}
		h := HostFit{Node: m.Name, Reason: reason, GPUProduct: n.Labels["nvidia.com/gpu.product"]}
		if reason == "" {
			h.Room = int(m.Room(need))
		}
		out.Hosts = append(out.Hosts, h)
	}
	if total.MilliCPU > 0 && total.Memory > 0 {
		out.Share = max(float64(need.MilliCPU)/float64(total.MilliCPU), float64(need.Memory)/float64(total.Memory))
	}
	return out
}

func selects(selector, labels map[string]string) bool {
	for k, v := range selector {
		if got, ok := labels[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// matchesNodeAffinity evaluates affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.
// Terms are OR'd; requirements within a term are AND'd.
func matchesNodeAffinity(affinity *corev1.Affinity, n *corev1.Node) bool {
	if affinity == nil || affinity.NodeAffinity == nil || affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return true
	}
	terms := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		return false
	}
	for _, term := range terms {
		if matchesNodeSelectorTerm(term, n) {
			return true
		}
	}
	return false
}

func matchesNodeSelectorTerm(term corev1.NodeSelectorTerm, n *corev1.Node) bool {
	for _, req := range term.MatchExpressions {
		if !matchesRequirement(req, n.Labels) {
			return false
		}
	}
	for _, req := range term.MatchFields {
		if req.Key == "metadata.name" {
			if !matchesRequirement(req, map[string]string{"metadata.name": n.Name}) {
				return false
			}
		}
	}
	return true
}

func matchesRequirement(req corev1.NodeSelectorRequirement, labels map[string]string) bool {
	val, exists := labels[req.Key]
	switch req.Operator {
	case corev1.NodeSelectorOpIn:
		return exists && slices.Contains(req.Values, val)
	case corev1.NodeSelectorOpNotIn:
		return !exists || !slices.Contains(req.Values, val)
	case corev1.NodeSelectorOpExists:
		return exists
	case corev1.NodeSelectorOpDoesNotExist:
		return !exists
	case corev1.NodeSelectorOpGt, corev1.NodeSelectorOpLt:
		if !exists || len(req.Values) != 1 {
			return false
		}
		a, errA := strconv.ParseInt(val, 10, 64)
		b, errB := strconv.ParseInt(req.Values[0], 10, 64)
		if errA != nil || errB != nil {
			return false
		}
		if req.Operator == corev1.NodeSelectorOpGt {
			return a > b
		}
		return a < b
	default:
		return false
	}
}

// blockingTaint is the first taint that keeps a pod with these tolerations off the node.
func blockingTaint(tolerations []corev1.Toleration, taints []corev1.Taint) *corev1.Taint {
next:
	for i := range taints {
		t := &taints[i]
		if t.Effect != corev1.TaintEffectNoSchedule && t.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		for _, o := range tolerations {
			equal := (o.Operator == "" || o.Operator == corev1.TolerationOpEqual) && o.Value == t.Value
			if (o.Effect == "" || o.Effect == t.Effect) && (o.Key == "" || o.Key == t.Key) &&
				(equal || o.Operator == corev1.TolerationOpExists) {
				continue next
			}
		}
		return t
	}
	return nil
}

// unverified names the hard scheduling rules of the pod that workerFit does not evaluate.
func unverified(spec *corev1.PodSpec) []string {
	var out []string
	add := func(present bool, rule string) {
		if present {
			out = append(out, rule)
		}
	}
	if a := spec.Affinity; a != nil {
		if a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
			for _, term := range a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
				for _, mf := range term.MatchFields {
					if mf.Key != "metadata.name" {
						add(true, "required node affinity field "+mf.Key)
					}
				}
			}
		}
		add(a.PodAffinity != nil && len(a.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0, "required pod affinity")
		add(a.PodAntiAffinity != nil && len(a.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0, "required pod anti-affinity")
	}
	spread, volume, port, other := false, false, false, false
	for _, t := range spec.TopologySpreadConstraints {
		spread = spread || t.WhenUnsatisfiable == corev1.DoNotSchedule
	}
	for _, v := range spec.Volumes {
		volume = volume || v.PersistentVolumeClaim != nil || v.Ephemeral != nil
	}
	for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
		for _, p := range c.Ports {
			port = port || p.HostPort != 0 || spec.HostNetwork
		}
		for name := range c.Resources.Requests {
			other = other || name != corev1.ResourceCPU && name != corev1.ResourceMemory && name != gpuResource
		}
	}
	add(spread, "topology spread")
	add(volume, "volume placement")
	add(port, "host ports")
	add(other, "resources other than CPU, memory and nvidia.com/gpu")
	add(len(spec.ResourceClaims) > 0, "resource claims")
	add(spec.SchedulerName != "" && spec.SchedulerName != corev1.DefaultSchedulerName && spec.SchedulerName != SchedulerName, "custom scheduler "+spec.SchedulerName)
	return out
}
