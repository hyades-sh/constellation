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
		if err := c.markDeletionCost(ctx, ns, surplus(pods, keep), "-1"); err != nil {
			return err
		}
	}
	return c.setReplicas(ctx, ns, deployment, replicas)
}

// ScaleDown shrinks a Deployment toward target without interrupting pods with in-flight work.
// When inFlight > 0 and busyConsumers accounts for every worker's pending messages by pod name,
// only idle pods are removed (and busy pods are protected with positive deletion cost). When
// inFlight > 0 cannot be attributed to specific pods, scale-down is deferred. It returns the
// resulting replica count.
func (c *Client) ScaleDown(ctx context.Context, ns, deployment string, target int, keep []string, inFlight int64, busyConsumers map[string]int64) (int, error) {
	_, pods, err := c.workers(ctx, ns, deployment)
	if err != nil {
		return 0, err
	}
	next, remove, protect := planScaleDown(pods, target, keep, inFlight, busyConsumers)
	if next >= len(pods) {
		return len(pods), nil
	}
	if err := c.markDeletionCost(ctx, ns, protect, "100"); err != nil {
		return len(pods), err
	}
	if err := c.markDeletionCost(ctx, ns, remove, "-1"); err != nil {
		return len(pods), err
	}
	if err := c.setReplicas(ctx, ns, deployment, next); err != nil {
		return len(pods), err
	}
	return next, nil
}

func (c *Client) markDeletionCost(ctx context.Context, ns string, pods []corev1.Pod, cost string) error {
	patch := []byte(`{"metadata":{"annotations":{"controller.kubernetes.io/pod-deletion-cost":"` + cost + `"}}}`)
	for _, p := range pods {
		if p.Annotations["controller.kubernetes.io/pod-deletion-cost"] == cost {
			continue
		}
		if _, err := c.cs.CoreV1().Pods(ns).Patch(ctx, p.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			return fmt.Errorf("mark %s deletion cost %s: %w", p.Name, cost, err)
		}
	}
	return nil
}

func (c *Client) setReplicas(ctx context.Context, ns, deployment string, replicas int) error {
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

const routerConsumerPrefix = "constellation-router:"

// planScaleDown chooses how far a Deployment can shrink without killing a pod that has in-flight
// messages, returning the new replica count, pods to mark for removal (-1), and busy pods to
// protect (+100).
func planScaleDown(pods []corev1.Pod, target int, keep []string, inFlight int64, busyConsumers map[string]int64) (int, []corev1.Pod, []corev1.Pod) {
	if len(pods) <= target {
		return len(pods), nil, nil
	}
	workerInFlight := inFlight
	for name, n := range busyConsumers {
		if strings.HasPrefix(name, routerConsumerPrefix) && n > 0 {
			workerInFlight -= n
		}
	}
	if workerInFlight <= 0 {
		if keep == nil {
			return target, nil, nil
		}
		return target, surplus(pods, keep), nil
	}
	var busy, idle []corev1.Pod
	var matched int64
	for _, p := range pods {
		if n := busyConsumers[p.Name]; n > 0 {
			matched += n
			busy = append(busy, p)
		} else {
			idle = append(idle, p)
		}
	}
	if matched < workerInFlight {
		// Unattributed in-flight work (e.g. RabbitMQ or consumer names that do not match pod names):
		// wait until in-flight drains instead of risking killing a busy pod.
		return len(pods), nil, nil
	}
	next := max(target, len(busy))
	wantRemove := len(pods) - next
	if wantRemove <= 0 {
		return len(pods), nil, nil
	}
	var remove []corev1.Pod
	if keep != nil {
		// Keep nodes already occupied by busy pods are already satisfied; match the remaining keep
		// slots against idle pods so surplus idle pods are removed first.
		remKeep := slices.Clone(keep)
		for _, p := range busy {
			if i := slices.Index(remKeep, p.Spec.NodeName); i >= 0 {
				remKeep = slices.Delete(remKeep, i, i+1)
			}
		}
		remove = surplus(idle, remKeep)
	}
	if len(remove) > wantRemove {
		remove = remove[:wantRemove]
	} else if len(remove) < wantRemove {
		chosen := map[string]bool{}
		for _, p := range remove {
			chosen[p.Name] = true
		}
		for _, p := range idle {
			if !chosen[p.Name] {
				remove = append(remove, p)
				if len(remove) == wantRemove {
					break
				}
			}
		}
	}
	return next, remove, busy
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
