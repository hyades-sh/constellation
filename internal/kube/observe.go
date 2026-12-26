package kube

import (
	"context"
	"fmt"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"slices"
	"strings"
)

type Placement struct {
	Ready, Desired                     int
	Nodes, Identity, Revision, PodUIDs string
	Stable                             bool
}

// LocalUIDs is kept separate from node counts. Pod list order is arbitrary.
func (s Placement) LocalUIDs(node string) []string {
	var ids []string
	for _, pair := range strings.Split(s.PodUIDs, ",") {
		host, uid, ok := strings.Cut(pair, "/")
		if ok && host == node {
			ids = append(ids, uid)
		}
	}
	return ids
}

// Placement includes pod identities and restart counts to detect changes between samples.
func (c *Client) Placement(ctx context.Context, ns, name string) (Placement, error) {
	var s Placement
	d, err := c.cs.AppsV1().Deployments(ns).Get(ctx, name, meta.GetOptions{})
	if err != nil {
		return s, err
	}
	sel, err := meta.LabelSelectorAsSelector(d.Spec.Selector)
	if err != nil {
		return s, err
	}
	pods, err := c.cs.CoreV1().Pods(ns).List(ctx, meta.ListOptions{LabelSelector: sel.String()})
	if err != nil {
		return s, err
	}
	s.Revision = string(d.UID) + "/" + d.Annotations["deployment.kubernetes.io/revision"]
	s.Desired = int(*d.Spec.Replicas)
	var nodes, ids, members []string
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil {
			continue
		}
		for _, cond := range p.Status.Conditions {
			if cond.Type == core.PodReady && cond.Status == core.ConditionTrue {
				s.Ready++
				members = append(members, p.Spec.NodeName+"/"+string(p.UID))
				nodes = append(nodes, p.Spec.NodeName)
				id := fmt.Sprintf("%s@%s/%s", p.Name, p.Spec.NodeName, p.UID)
				for _, cs := range p.Status.ContainerStatuses {
					id += fmt.Sprintf("/%s/%d", cs.Name, cs.RestartCount)
				}
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(members)
	s.PodUIDs = strings.Join(members, ",")
	slices.Sort(nodes)
	slices.Sort(ids)
	s.Nodes = strings.Join(nodes, ",")
	s.Identity = strings.Join(ids, ",")
	s.Stable = s.Ready > 0 && s.Ready == s.Desired && len(pods.Items) == s.Ready
	return s, nil
}

// RedisBudget reads the effective container limit from the single Redis pod.
// Only a dedicated, single-container Redis deployment is supported.
func (c *Client) RedisBudget(ctx context.Context, ns, name string) (float64, string, string, error) {
	dep, err := c.cs.AppsV1().Deployments(ns).Get(ctx, name, meta.GetOptions{})
	if err != nil {
		return 0, "", "", err
	}
	selector, err := meta.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		return 0, "", "", err
	}
	pods, err := c.cs.CoreV1().Pods(ns).List(ctx, meta.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return 0, "", "", err
	}
	if len(pods.Items) != 1 {
		return 0, "", "", fmt.Errorf("expected one dedicated Redis pod for %s", name)
	}
	p := pods.Items[0]
	if p.DeletionTimestamp != nil || len(p.Spec.Containers) != 1 || len(p.Status.ContainerStatuses) != 1 || !p.Status.ContainerStatuses[0].Ready {
		return 0, "", "", fmt.Errorf("expected one ready Redis container for %s", name)
	}
	cores := 1.
	if q, ok := p.Spec.Containers[0].Resources.Limits[core.ResourceCPU]; ok && q.Sign() > 0 {
		cores = min(cores, q.AsApproximateFloat64())
	}
	return cores, p.Spec.NodeName, fmt.Sprintf("%s/%d", p.UID, p.Status.ContainerStatuses[0].RestartCount), nil
}

// BrokerPod identifies a dedicated RabbitMQ pod, including a StatefulSet replica.
// A zero limit denotes an unbounded container, not a one-core limit.
type BrokerPod struct {
	UID, Node string
	Restarts  int32
	Limit     float64
}

func (c *Client) BrokerPod(ctx context.Context, ns, name string) (BrokerPod, error) {
	pods, err := c.cs.CoreV1().Pods(ns).List(ctx, meta.ListOptions{FieldSelector: "metadata.name=" + name})
	if err != nil {
		return BrokerPod{}, err
	}
	for _, p := range pods.Items {
		if p.Name != name {
			continue
		}
		if p.DeletionTimestamp != nil || len(p.Spec.Containers) != 1 || len(p.Status.ContainerStatuses) != 1 || !p.Status.ContainerStatuses[0].Ready {
			break
		}
		return BrokerPod{UID: string(p.UID), Node: p.Spec.NodeName, Restarts: p.Status.ContainerStatuses[0].RestartCount, Limit: p.Spec.Containers[0].Resources.Limits.Cpu().AsApproximateFloat64()}, nil
	}
	return BrokerPod{}, fmt.Errorf("expected a dedicated ready single-container RabbitMQ pod %q", name)
}
