package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/kemalcanbora/constellation/internal/kube"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// A broker ACK includes a successful transfer. Its CPU cost belongs to this
// broker even when the worker that completes the message runs elsewhere.
type rabbitCPU struct {
	Generation int64     `json:"generation"`
	At         time.Time `json:"at"`
	PodUID     string    `json:"podUID"`
	Node       string    `json:"node"`
	Seconds    float64   `json:"seconds"`
	Cores      float64   `json:"cores"`
	Limit      float64   `json:"limitCores"`
	Acks       int64     `json:"acks"`
	Cost       *float64  `json:"microsecondsPerAck"`
	Ceiling    *float64  `json:"estimatedMaxAckPerSec"`
}

type cpuReading struct {
	pod   kube.BrokerPod
	at    time.Time
	nanos float64
	acks  int64
}

func profileRabbit(first, last cpuReading, generation int64) (rabbitCPU, bool) {
	dt := last.at.Sub(first.at).Seconds()
	if first.pod != last.pod || dt < 8 || dt > 15 || last.nanos < first.nanos || last.acks < first.acks {
		return rabbitCPU{}, false
	}
	used := (last.nanos - first.nanos) * 1e-9
	p := rabbitCPU{Generation: generation, At: last.at.UTC(), PodUID: last.pod.UID, Node: last.pod.Node, Seconds: dt, Cores: used / dt, Limit: last.pod.Limit, Acks: last.acks - first.acks}
	if p.Acks > 0 && used > 0 {
		cost := used * 1e6 / float64(p.Acks)
		p.Cost = &cost
		if p.Limit > 0 {
			rate := p.Limit * 1e6 / cost
			p.Ceiling = &rate
		}
	}
	return p, true
}

func (a agent) collectRabbit(ctx context.Context, obj *unstructured.Unstructured, node string, o observer, q queueSpec) {
	var prev cpuReading
	var b broker
	defer func() {
		if b != nil {
			b.Close()
		}
	}()
	sample := func() error {
		pod, err := a.cluster.BrokerPod(ctx, o.ns, q.DedicatedPod)
		if err != nil {
			return err
		}
		if pod.Node != node {
			prev = cpuReading{}
			return nil
		}
		if b == nil {
			b, err = a.openBroker(ctx, o, q)
			if err != nil {
				return err
			}
		}
		path, err := cpuCounter(pod.UID)
		if err != nil {
			return err
		}
		s, err := b.sample(ctx, reading{})
		if err != nil {
			return err
		}
		nanos, err := cpuNanos(path)
		if err != nil {
			return err
		}
		cur := cpuReading{pod, time.Now(), nanos, s.acked}
		report, ok := profileRabbit(prev, cur, obj.GetGeneration())
		prev = cur
		if !ok {
			return nil
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": obj.GetUID()}, "status": map[string]any{"brokerCPU": report}})
		if err != nil {
			return err
		}
		_, err = a.consumers.Patch(ctx, obj.GetName(), types.MergePatchType, patch, meta.PatchOptions{}, "status")
		return err
	}
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		if err := sample(); err != nil {
			prev = cpuReading{}
			log.Printf("%s RabbitMQ CPU: %v", obj.GetName(), err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func rabbitProfileStatus(status map[string]any, obj *unstructured.Unstructured, now time.Time) {
	raw, _, _ := unstructured.NestedMap(obj.Object, "status", "brokerCPU")
	var p rabbitCPU
	status["profileSource"] = "RabbitMQ"
	status["profileState"] = "WaitingForSamples"
	if decodeField(raw, &p) != nil || p.Generation != obj.GetGeneration() || now.Sub(p.At) > 30*time.Second || p.At.After(now.Add(5*time.Second)) {
		status["profileMessage"] = fmt.Sprintf("waiting for a fresh RabbitMQ CPU sample for generation %d", obj.GetGeneration())
		return
	}
	status["profileState"] = "Ready"
}
