package cli

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/capacity"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Use Redis TIME, not the individual Jetson clocks. Leave one measurement
// interval between rounds for publication, discovery and resynchronization.
const fleetPeriod = 20 * time.Second
const endpointTolerance = 250 * time.Millisecond

type nodeInterval struct {
	StartUS  int64   `json:"startUS"`
	EndUS    int64   `json:"endUS"`
	Pods     int     `json:"pods"`
	CPU      float64 `json:"cpuSeconds"`
	GPU      float64 `json:"gpuSeconds"`
	StartACK int64   `json:"startACK"`
	ACK      int64   `json:"acked"`
	Redis    float64 `json:"redisSeconds"`
	Calls    int64   `json:"calls"`
}

func waitForRound(ctx context.Context, s reading) bool {
	if s.Ready <= 1 {
		return true
	}
	wait := s.redisAt.Truncate(fleetPeriod).Add(fleetPeriod).Sub(s.redisAt) - time.Since(s.at)
	if wait < 0 {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(wait):
		return true
	}
}

// A constant-size membership fingerprint avoids duplicating the full
// pod list on every node in the Consumer object.
func membership(s reading) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(s.Identity)))
}

func (r *nodeReport) recordInterval(first reading, w costWindow, node string) {
	r.Identity = membership(first)
	r.MHz = w.MHz
	r.Interval = &nodeInterval{StartUS: first.redisAt.UnixMicro(), EndUS: w.redisEnd.UnixMicro(), Pods: len(first.LocalUIDs(node)), CPU: w.reference.CPUSeconds, GPU: w.gpuSeconds, StartACK: first.acked, ACK: w.ACK, Redis: w.reference.RedisSeconds, Calls: w.reference.Calls}
}

// The first node in the sorted placement supplies the one group-wide ACK
// and Redis delta. Sum CPU (and exclusive-device time) exactly once per host.
func fleetMeasurement(s reading, reports map[string]nodeReport) (capacity.Fleet, error) {
	nodes := strings.Split(s.Nodes, ",")
	if len(nodes) != s.Ready || s.Ready < 2 {
		return capacity.Fleet{}, fmt.Errorf("incomplete placement")
	}
	counts := map[string]int{}
	for _, node := range nodes {
		counts[node]++
	}
	key := membership(s)
	var first *nodeInterval
	var cpu, gpu, cycles float64
	haveFrequency := true
	for _, node := range nodes {
		count := counts[node]
		if count == 0 {
			continue
		}
		delete(counts, node)
		r := reports[node]
		v := r.Interval
		if r.Message != "" && v == nil {
			return capacity.Fleet{}, fmt.Errorf("%s: %s", node, r.Message)
		}
		if r.Identity != key || v == nil || v.Pods != count || v.ACK <= 0 || v.CPU < 0 || v.GPU < 0 || v.StartUS <= 0 || v.StartACK < 0 || v.StartACK+v.ACK > s.acked {
			return capacity.Fleet{}, fmt.Errorf("waiting for all workers on %s", node)
		}
		if first == nil {
			first = v
		}
		// Every endpoint uses the same monotone Redis group counters.
		if (v.StartUS < first.StartUS && v.StartACK > first.StartACK) ||
			(v.StartUS > first.StartUS && v.StartACK < first.StartACK) ||
			(v.EndUS < first.EndUS && v.StartACK+v.ACK > first.StartACK+first.ACK) ||
			(v.EndUS > first.EndUS && v.StartACK+v.ACK < first.StartACK+first.ACK) {
			return capacity.Fleet{}, fmt.Errorf("inconsistent group counters")
		}
		skew := float64(endpointTolerance.Microseconds())
		if math.Abs(float64(v.StartUS-first.StartUS)) > skew || math.Abs(float64(v.EndUS-first.EndUS)) > skew || math.Abs(float64(v.EndUS-v.StartUS)-10e6) > skew {
			return capacity.Fleet{}, fmt.Errorf("waiting for aligned Redis windows")
		}
		cpu += v.CPU
		gpu += v.GPU
		cycles += v.CPU * r.MHz * 1e6
		if r.MHz <= 0 {
			haveFrequency = false
		}
	}
	if cpu <= 0 {
		return capacity.Fleet{}, fmt.Errorf("no CPU time measured")
	}
	dt := float64(first.EndUS-first.StartUS) / 1e6
	scale := 1000 / float64(first.ACK)
	f := capacity.Fleet{Replicas: s.Ready, Placement: s.Nodes, Identity: key, EndUS: first.EndUS, Seconds: dt, Acked: first.ACK, Rate: float64(first.ACK) / dt, WorkerMS: dt * scale * float64(s.Ready), Cost: capacity.Cost{CycleMS: dt * scale, CPUMS: cpu * scale, GPUMS: gpu * scale}}
	if haveFrequency {
		f.Cycles = cycles / float64(first.ACK)
	}
	if s.redisID != "" {
		f.ServiceMS = first.Redis * scale
		f.Calls = float64(first.Calls) / float64(first.ACK)
	}
	return f, nil
}

type fleetProfile struct {
	Scope       profileScope               `json:"scope"`
	Measurement capacity.Fleet             `json:"measurement"`
	Model       *capacity.PlacementProfile `json:"model,omitempty"`
	Note        string                     `json:"note,omitempty"`
}

func applyFleet(status map[string]any, obj *unstructured.Unstructured, s reading, reports map[string]nodeReport) bool {
	scope := scopeFor(obj, s)
	var saved fleetProfile
	if raw, ok, _ := unstructured.NestedMap(obj.Object, "status", "fleetProfile"); ok {
		if decodeField(raw, &saved) != nil || saved.Scope != scope {
			saved = fleetProfile{}
		}
	}
	sample, err := fleetMeasurement(s, reports)
	if err == nil && (sample.Identity != saved.Measurement.Identity || sample.EndUS > saved.Measurement.EndUS) {
		saved = fleetProfile{Scope: scope, Measurement: sample}
		gpu, _, _ := unstructured.NestedBool(obj.Object, "spec", "exclusiveJetsonGPU")
		switch {
		case gpu:
			saved.Note = "Exclusive GPU costs measured. CPU placement transfer disabled."
		case s.redisID == "":
			saved.Note = "Shared or external Redis. No isolated service budget."
		default:
			hardware := map[string]capacity.Node{}
			for node, r := range reports {
				hardware[node] = r.hardware()
			}
			model, e := sample.FitPlacement(strings.Split(s.Nodes, ","), hardware)
			if e != nil {
				saved.Note = e.Error()
			} else {
				model.Batch, model.Revision, model.RedisNode, model.Quota = s.batch, s.Revision, s.redisNode, s.quota
				saved.Model = &model
			}
		}
	}
	if saved.Measurement.Replicas == 0 {
		if err != nil && s.Ready > 1 {
			status["profileMessage"] = err.Error()
		}
		return false
	}
	status["fleetProfile"] = saved
	same := saved.Measurement.Identity == membership(s)
	if same {
		status["costPerMessage"] = saved.Measurement.Cost
		status["profileSource"] = "Aggregate"
		status["profileState"] = "CostOnly"
		if saved.Note != "" {
			status["profileMessage"] = saved.Note
		}
	}
	if saved.Model == nil {
		return same
	}
	status["profile"] = saved.Model
	if same {
		// The fit used this placement. Reporting it as a prediction would
		// compare the measured rate with itself.
		status["profileState"] = "Fitted"
		return true
	}
	for _, node := range strings.Split(s.Nodes, ",") {
		if _, ok := reports[node]; !ok {
			return false
		}
	}
	rate, e := saved.Model.Rate(strings.Split(s.Nodes, ","))
	if e != nil {
		return false
	}
	status["profileSource"] = "Aggregate"
	status["profileState"] = "Ready"
	status["forecastMsgPerSec"] = math.Min(rate, 1000*s.quota/saved.Model.ServiceMS)
	return true
}
