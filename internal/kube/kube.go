// Package kube connects to a cluster the way kubectl does and reads it into a measure.Snapshot.
// Cluster queries are read-only.
package kube

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/kemalcanbora/constellation/internal/measure"
)

const gpuResource corev1.ResourceName = "nvidia.com/gpu"

// Client is a connection to one cluster.
type Client struct {
	Context string // kubeconfig context in use
	Server  string // API server URL
	cs      kubernetes.Interface
	cfg     *rest.Config // nil in the agent
}

// Connect follows kubectl's rules: kubeconfig "" means $KUBECONFIG, else ~/.kube/config;
// context "" means the kubeconfig's current context.
func Connect(kubeconfig, kubeContext string) (*Client, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules.ExplicitPath = kubeconfig
	}
	cfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules,
		&clientcmd.ConfigOverrides{CurrentContext: kubeContext})
	raw, err := cfg.RawConfig()
	if err != nil {
		return nil, fmt.Errorf("read kubeconfig: %w", err)
	}
	name := kubeContext
	if name == "" {
		name = raw.CurrentContext
	}
	if _, ok := raw.Contexts[name]; !ok {
		return nil, fmt.Errorf("context %q not found in the kubeconfig", name)
	}
	config, err := cfg.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("context %q: %w", name, err)
	}
	config.Timeout = 15 * time.Second
	cs, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("context %q: %w", name, err)
	}
	return &Client{Context: name, Server: config.Host, cs: cs, cfg: config}, nil
}

// Snapshot reads the nodes and the unfinished pods once.
func (c *Client) Snapshot(ctx context.Context) (measure.Snapshot, error) {
	snap := measure.Snapshot{Context: c.Context, Server: c.Server}
	v, err := c.cs.Discovery().ServerVersion()
	if err != nil {
		return snap, fmt.Errorf("cannot reach the cluster of context %q at %s: %w", c.Context, c.Server, err)
	}
	snap.Version = v.GitVersion

	nodes, pods, err := c.nodesAndPods(ctx)
	if err != nil {
		return snap, err
	}
	snap.Nodes, snap.Pending = usage(nodes, pods)
	return snap, nil
}

// nodesAndPods lists all nodes and the unfinished pods of all namespaces.
func (c *Client) nodesAndPods(ctx context.Context) ([]corev1.Node, []corev1.Pod, error) {
	nodes, err := c.cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("list nodes: %w", err)
	}
	pods, err := c.cs.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: "status.phase!=Succeeded,status.phase!=Failed",
	})
	if err != nil {
		return nil, nil, fmt.Errorf("list pods: %w", err)
	}
	return nodes.Items, pods.Items, nil
}

// usage adds up what the pods request on each node, sorted by node name, and collects the pods
// that have no node.
func usage(nodes []corev1.Node, pods []corev1.Pod) ([]measure.Node, []measure.PendingPod) {
	var out []measure.Node
	var waiting []measure.PendingPod
	index := make(map[string]int, len(nodes))
	for i := range nodes {
		index[nodes[i].Name] = i
		out = append(out, node(&nodes[i]))
	}
	for i := range pods {
		p := &pods[i]
		if p.Spec.NodeName == "" {
			if p.Status.Phase == corev1.PodPending {
				waiting = append(waiting, pending(p))
			}
			continue
		}
		if j, ok := index[p.Spec.NodeName]; ok {
			out[j].Requested = out[j].Requested.Add(podRequests(p))
			out[j].Pods++
		}
	}
	measure.SortNodes(out)
	return out, waiting
}

func node(n *corev1.Node) measure.Node {
	out := measure.Node{
		Name:        n.Name,
		Arch:        n.Labels["kubernetes.io/arch"],
		GPUModel:    n.Labels["nvidia.com/gpu.product"],
		Schedulable: !n.Spec.Unschedulable,
		Allocatable: resources(n.Status.Allocatable),
		MaxPods:     n.Status.Allocatable.Pods().Value(),
	}
	if out.Arch == "" {
		out.Arch = n.Status.NodeInfo.Architecture
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			out.Ready = c.Status == corev1.ConditionTrue
		}
	}
	for i := range n.Spec.Taints {
		t := &n.Spec.Taints[i]
		if t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute {
			out.Schedulable = false
			out.Taints = append(out.Taints, t.ToString())
		}
	}
	return out
}

func resources(l corev1.ResourceList) measure.Resources {
	r := measure.Resources{MilliCPU: l.Cpu().MilliValue(), Memory: l.Memory().Value()}
	if q, ok := l[gpuResource]; ok {
		r.GPU = q.Value()
	}
	return r
}

func containerResources(c corev1.Container) measure.Resources {
	r := resources(c.Resources.Requests)
	if r.GPU == 0 {
		if q, ok := c.Resources.Limits[gpuResource]; ok {
			r.GPU = q.Value()
		}
	}
	return r
}

// podRequests is what the scheduler reserves for a pod: the larger of (its containers plus its
// sidecars) and (each regular init container plus the sidecars started before it), plus the pod
// overhead. Sidecars are init containers with restartPolicy Always.
func podRequests(p *corev1.Pod) measure.Resources {
	var containers, sidecars, initPeak measure.Resources
	for _, c := range p.Spec.Containers {
		containers = containers.Add(containerResources(c))
	}
	for _, c := range p.Spec.InitContainers {
		r := containerResources(c)
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecars = sidecars.Add(r)
			continue
		}
		initPeak = initPeak.Max(r.Add(sidecars))
	}
	return containers.Add(sidecars).Max(initPeak).Add(resources(p.Spec.Overhead))
}

func pending(p *corev1.Pod) measure.PendingPod {
	out := measure.PendingPod{Namespace: p.Namespace, Name: p.Name}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			out.Reason, out.Message = c.Reason, c.Message
		}
	}
	return out
}

// NewClient wraps an authenticated Kubernetes client.
func NewClient(cs kubernetes.Interface) *Client { return &Client{cs: cs} }

// ProfilerEndpoints returns pod IPs of running constellation-profiler pods in ns, keyed by node name.
func (c *Client) ProfilerEndpoints(ctx context.Context, ns string) (map[string]string, error) {
	list, err := c.cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: "app=constellation-profiler"})
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(list.Items))
	for _, p := range list.Items {
		if p.Status.Phase == corev1.PodRunning && p.Spec.NodeName != "" && p.Status.PodIP != "" {
			out[p.Spec.NodeName] = p.Status.PodIP
		}
	}
	return out, nil
}
