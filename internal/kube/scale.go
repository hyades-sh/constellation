package kube

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// SchedulerName in a pod template hands the choice of the node to the agent. Pods with any other
// scheduler are never bound by it.
const SchedulerName = "constellation"

// Scale sets the replica count of a Deployment. When it shrinks, keep lists the nodes of the
// workers that stay, one entry per worker, and the others are marked to be removed first. With
// keep nil Kubernetes chooses.
func (c *Client) Scale(ctx context.Context, ns, deployment string, replicas int, keep []string) error {
	if keep != nil {
		_, pods, err := c.workers(ctx, ns, deployment)
		if err != nil {
			return err
		}
		for _, p := range surplus(pods, keep) {
			patch := []byte(`{"metadata":{"annotations":{"controller.kubernetes.io/pod-deletion-cost":"-1"}}}`)
			if _, err := c.cs.CoreV1().Pods(ns).Patch(ctx, p.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
				return fmt.Errorf("mark %s for removal: %w", p.Name, err)
			}
		}
	}
	deployments := c.cs.AppsV1().Deployments(ns)
	scale, err := deployments.GetScale(ctx, deployment, metav1.GetOptions{})
	if err == nil {
		scale.Spec.Replicas = int32(replicas)
		_, err = deployments.UpdateScale(ctx, deployment, scale, metav1.UpdateOptions{})
	}
	if err != nil {
		return fmt.Errorf("scale %s to %d: %w", deployment, replicas, err)
	}
	return nil
}

// workers returns the pod template and the pods of a Deployment that are not being deleted.
func (c *Client) workers(ctx context.Context, ns, deployment string) (*corev1.PodSpec, []corev1.Pod, error) {
	d, err := c.cs.AppsV1().Deployments(ns).Get(ctx, deployment, metav1.GetOptions{})
	if err != nil {
		return nil, nil, err
	}
	selector, err := metav1.LabelSelectorAsSelector(d.Spec.Selector)
	if err != nil {
		return nil, nil, err
	}
	list, err := c.cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return nil, nil, err
	}
	pods := slices.DeleteFunc(list.Items, func(p corev1.Pod) bool { return p.DeletionTimestamp != nil })
	return &d.Spec.Template.Spec, pods, nil
}

// surplus returns the pods beyond keep.
func surplus(pods []corev1.Pod, keep []string) []corev1.Pod {
	keep = slices.Clone(keep)
	var out []corev1.Pod
	for _, p := range pods {
		if i := slices.Index(keep, p.Spec.NodeName); i >= 0 {
			keep = slices.Delete(keep, i, i+1)
		} else {
			out = append(out, p)
		}
	}
	return out
}

// PlaceWorkers binds the waiting pods of a Deployment that uses SchedulerName: first to the target
// nodes that lack a worker, then to the node with the fewest workers. It returns the nodes used. It
// refuses pods with scheduling rules it cannot check.
func (c *Client) PlaceWorkers(ctx context.Context, ns, deployment string, target []string) ([]string, error) {
	spec, workers, err := c.workers(ctx, ns, deployment)
	if err != nil {
		return nil, err
	}
	var waiting []corev1.Pod
	var placed []string
	for _, p := range workers {
		switch {
		case p.Spec.NodeName != "":
			placed = append(placed, p.Spec.NodeName)
		case p.Spec.SchedulerName == SchedulerName:
			waiting = append(waiting, p)
		}
	}
	if len(waiting) == 0 {
		return nil, nil
	}
	nodes, pods, err := c.nodesAndPods(ctx)
	if err != nil {
		return nil, err
	}
	fit := workerFit(spec, nodes, pods)
	if len(fit.Unverified) > 0 {
		return nil, fmt.Errorf("cannot place pods with %s; remove schedulerName: %s", strings.Join(fit.Unverified, ", "), SchedulerName)
	}
	chosen := chooseNodes(len(waiting), target, placed, fit.Hosts)
	for i, node := range chosen {
		p := &waiting[i]
		b := &corev1.Binding{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: p.Name, UID: p.UID},
			Target: corev1.ObjectReference{Kind: "Node", Name: node}}
		if err := c.cs.CoreV1().Pods(ns).Bind(ctx, b, metav1.CreateOptions{}); err != nil {
			return chosen[:i], fmt.Errorf("bind %s to %s: %w", p.Name, node, err)
		}
	}
	if len(chosen) < len(waiting) {
		return chosen, fmt.Errorf("%d workers fit on no node", len(waiting)-len(chosen))
	}
	return chosen, nil
}

// chooseNodes picks a node for each of n waiting workers; fewer if there is no room.
func chooseNodes(n int, target, placed []string, hosts []HostFit) []string {
	missing := slices.Clone(target)
	count, room := map[string]int{}, map[string]int{}
	for _, node := range placed {
		count[node]++
		if i := slices.Index(missing, node); i >= 0 {
			missing = slices.Delete(missing, i, i+1)
		}
	}
	for _, h := range hosts {
		room[h.Node] = h.Room
	}
	var out []string
	for len(out) < n {
		node := ""
		if i := slices.IndexFunc(missing, func(m string) bool { return room[m] > 0 }); i >= 0 {
			node = missing[i]
			missing = slices.Delete(missing, i, i+1)
		} else {
			for _, h := range hosts {
				if room[h.Node] > 0 && (node == "" || count[h.Node] < count[node]) {
					node = h.Node
				}
			}
		}
		if node == "" {
			break
		}
		room[node]--
		count[node]++
		out = append(out, node)
	}
	return out
}
