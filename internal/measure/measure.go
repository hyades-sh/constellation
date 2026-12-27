// Package measure describes a cluster's capacity: per node what is allocatable, what the pods on
// it already request, and how many more pods of a given size fit. It does not talk to Kubernetes;
// internal/kube fills it in, and the agent will reuse it.
package measure

import (
	"errors"
	"sort"
)

// Resources is an amount of CPU, memory and GPUs.
type Resources struct {
	MilliCPU int64 // thousandths of a core
	Memory   int64 // bytes
	GPU      int64 // nvidia.com/gpu
}

// Add returns r + o.
func (r Resources) Add(o Resources) Resources {
	return Resources{r.MilliCPU + o.MilliCPU, r.Memory + o.Memory, r.GPU + o.GPU}
}

// Sub returns r - o.
func (r Resources) Sub(o Resources) Resources {
	return Resources{r.MilliCPU - o.MilliCPU, r.Memory - o.Memory, r.GPU - o.GPU}
}

// Max returns the larger value of each resource.
func (r Resources) Max(o Resources) Resources {
	return Resources{max(r.MilliCPU, o.MilliCPU), max(r.Memory, o.Memory), max(r.GPU, o.GPU)}
}

// Node is one node of the cluster.
type Node struct {
	Name        string
	Arch        string   // kubernetes.io/arch, e.g. amd64 or arm64
	GPUModel    string   // nvidia.com/gpu.product label, if present
	Ready       bool     // NodeReady condition is True
	Schedulable bool     // not cordoned and no NoSchedule/NoExecute taint
	Taints      []string // the NoSchedule/NoExecute taints, as key=value:Effect
	Allocatable Resources
	Requested   Resources // sum of the requests of the unfinished pods on the node
	MaxPods     int64     // allocatable pods
	Pods        int64     // unfinished pods on the node
}

// Free is what is left for new pods; never negative.
func (n Node) Free() Resources {
	f := n.Allocatable.Sub(n.Requested)
	return Resources{max(f.MilliCPU, 0), max(f.Memory, 0), max(f.GPU, 0)}
}

// Room is how many more pods requesting req have space on the node. Without requests only the pod
// limit counts. It does not check whether the node accepts pods.
func (n Node) Room(req Resources) int64 {
	room := max(n.MaxPods-n.Pods, 0)
	if req != (Resources{}) {
		room = min(room, fitCount(n.Free(), req))
	}
	return room
}

// PendingPod is a pod that the scheduler has not placed on any node.
type PendingPod struct {
	Namespace, Name string
	Reason, Message string // from the PodScheduled=False condition, if any
}

// Snapshot is the state of one cluster at one moment.
type Snapshot struct {
	Context string // kubeconfig context
	Server  string // API server URL
	Version string // Kubernetes version
	Nodes   []Node // sorted by name
	Pending []PendingPod
}

var errEmptyRequest = errors.New("the pod requests no CPU, memory or GPU, so any number would fit")

// Fits returns how many pods requesting req fit on each node, and in total. A pod has to fit on a
// single node, so free space is never added up across nodes: four nodes with half a core free each
// fit no pod that asks for one core. Nodes that are not ready or not schedulable fit none.
func (s Snapshot) Fits(req Resources) (perNode map[string]int64, total int64, err error) {
	if req.MilliCPU <= 0 && req.Memory <= 0 && req.GPU <= 0 {
		return nil, 0, errEmptyRequest
	}
	perNode = make(map[string]int64, len(s.Nodes))
	for _, n := range s.Nodes {
		k := int64(0)
		if n.Ready && n.Schedulable {
			k = n.Room(req)
		}
		perNode[n.Name] = k
		total += k
	}
	return perNode, total, nil
}

// fitCount is how many times req fits into free, counting only the resources req asks for.
func fitCount(free, req Resources) int64 {
	k := int64(-1) // no limit yet
	limit := func(f, r int64) {
		if r > 0 && (k < 0 || f/r < k) {
			k = f / r
		}
	}
	limit(free.MilliCPU, req.MilliCPU)
	limit(free.Memory, req.Memory)
	limit(free.GPU, req.GPU)
	return max(k, 0)
}

// SortNodes orders nodes by name.
func SortNodes(nodes []Node) {
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Name < nodes[j].Name })
}
