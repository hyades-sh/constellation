package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/redis/go-redis/v9"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// A sample is scoped to a Consumer generation, Deployment revision and Redis
// process. Pod identity guards the measurement, but scaling preserves the fit.
type profileScope struct {
	Generation int64   `json:"generation"`
	Revision   string  `json:"revision"`
	Batch      int     `json:"batch"`
	RedisID    string  `json:"redisID"`
	RedisNode  string  `json:"redisNode"`
	Quota      float64 `json:"quota"`
}

func scopeFor(obj *unstructured.Unstructured, s reading) profileScope {
	return profileScope{obj.GetGeneration(), s.Revision, s.batch, s.redisID, s.redisNode, s.quota}
}

type nodeReport struct {
	Interval *nodeInterval `json:"interval"`
	Scope    profileScope  `json:"scope"`
	At       time.Time     `json:"at"`
	MHz      float64       `json:"mhz"`
	PingMS   float64       `json:"pingMS"`
	// Explicit null clears a superseded value in a JSON merge patch.
	Reference *capacity.Reference `json:"reference"`
	Cost      *capacity.Cost      `json:"cost"`
	NextCost  *capacity.Cost      `json:"nextCost"`
	Changed   bool                `json:"changed"`
	Identity  string              `json:"identity"`
	Message   string              `json:"message"`
	GPUModel  string              `json:"gpuModel,omitempty"`
}

// Only stream reads and acknowledgments are attributed to the worker.
// Other traffic (including this collector's PINGs) must not inflate the RTT term.
func streamCalls(info string) (int64, int64, error) {
	var reads, acks int64
	for _, line := range strings.Split(info, "\n") {
		key, fields, _ := strings.Cut(strings.TrimSpace(line), ":")
		if key != "cmdstat_xreadgroup" && key != "cmdstat_xack" {
			continue
		}
		raw, _, _ := strings.Cut(fields, ",")
		n, err := strconv.ParseInt(strings.TrimPrefix(raw, "calls="), 10, 64)
		if err != nil || n < 0 || !strings.HasPrefix(raw, "calls=") {
			return 0, 0, fmt.Errorf("invalid Redis stream command counters")
		}
		if key == "cmdstat_xreadgroup" {
			reads = n
		} else {
			acks = n
		}
	}
	return reads, acks, nil
}

func passiveNode(ctx context.Context, r *redis.Client) (float64, float64, error) {
	policies, _ := filepath.Glob("/sys/devices/system/cpu/cpufreq/policy*/scaling_cur_freq")
	var mhz float64
	var count int
	var delays []float64
	for range 5 {
		for _, path := range policies {
			if v, e := counter(path); e == nil && v > 0 {
				mhz += v / 1000
				count++
			}
		}
		start := time.Now()
		if err := r.Ping(ctx).Err(); err != nil {
			return 0, 0, err
		}
		delays = append(delays, float64(time.Since(start))/float64(time.Millisecond))
	}
	slices.Sort(delays)
	if count > 0 {
		mhz /= float64(count)
	}
	return mhz, delays[len(delays)/2], nil
}

// localGPUModel identifies the local Jetson GPU chip (from /sys/devices/gpu.0/uevent
// on JetPack 5 or /sys/devices/platform/gpu.0/uevent on JetPack 6, readable inside
// unprivileged containers) without root privileges.
func localGPUModel() string {
	for _, base := range []string{"/sys/devices/gpu.0", "/sys/devices/platform/gpu.0"} {
		if m := gpuModelFrom(base + "/uevent"); m != "" {
			return m
		}
	}
	return ""
}

func gpuModelFrom(ueventPath string) string {
	raw, err := os.ReadFile(ueventPath)
	if err != nil {
		return ""
	}
	var ofName, compat string
	for _, line := range strings.Split(string(raw), "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok || v == "" {
			continue
		}
		switch k {
		case "OF_NAME":
			ofName = v
		case "OF_COMPATIBLE_0":
			compat = strings.TrimPrefix(v, "nvidia,")
		}
	}
	if ofName != "" && ofName != "gpu" {
		return ofName
	}
	return compat
}

// Keep the cost history local to one uninterrupted series of comparable jobs.
type costSeries struct {
	scope    profileScope
	identity string
	learner  capacity.AdaptiveCost
}

func (series *costSeries) record(report *nodeReport, first reading, w costWindow, gpu bool) {
	if report.Scope != series.scope || first.Identity != series.identity {
		*series = costSeries{scope: report.Scope, identity: first.Identity}
	}
	changed, ok := series.learner.Observe(w.Actual, w.ACK, defaultCostHalfLife, defaultCostSigma)
	if !ok {
		report.Message = "Invalid resource counters"
		return
	}
	next, _ := series.learner.Predict()
	report.Changed, report.NextCost = changed, &next
	report.Identity = first.Identity
	report.Cost = &w.Actual
	report.MHz = w.MHz
	// Use observed costs, not the smoothed forecast, as the transfer reference.
	if !gpu && first.redisID != "" && w.reference.Calls > 0 {
		report.Reference = &w.reference
	}
}

func (a agent) collect(ctx context.Context, obj *unstructured.Unstructured, node string) {
	var spec consumerSpec
	if decodeField(obj.Object["spec"], &spec) != nil {
		return
	}
	o, err := spec.observer(obj.GetNamespace())
	if err != nil {
		return
	}
	if !spec.Queue.redis() {
		if spec.Queue.DedicatedPod != "" {
			a.collectRabbit(ctx, obj, node, o, spec.Queue)
		}
		return
	}
	o.commandStats = true
	o.localNode = node
	r, err := a.redisClient(ctx, obj.GetNamespace(), spec.Queue, -1)
	if err != nil {
		log.Printf("%s collector %s: %v", obj.GetName(), node, err)
		return
	}
	defer r.Close()
	var last nodeReport
	var series costSeries
	for ctx.Err() == nil {
		s, err := o.read(ctx, a.cluster, r)
		pause := 5 * time.Second
		local := err == nil && s.Stable && len(s.LocalUIDs(node)) > 0 && s.busy(s)
		if !local {
			series = costSeries{}
		}
		if err == nil && s.Stable && (local || last.Scope != scopeFor(obj, s) || time.Since(last.At) >= time.Minute) {
			report := nodeReport{Scope: scopeFor(obj, s), GPUModel: localGPUModel()}
			report.MHz, report.PingMS, err = passiveNode(ctx, r)
			if err == nil && local && waitForRound(ctx, s) {
				// Start after connection setup and the PING sample.
				first, e := o.read(ctx, a.cluster, r)
				if e != nil {
					err = e
				} else if first.Placement == s.Placement && first.busy(s) && scopeFor(obj, first) == report.Scope {
					w, ok, e := measureCost(ctx, o, a.cluster, r, first, spec.ExclusiveGPU, false)
					switch {
					case e != nil:
						report.Message = e.Error()
					case !ok:
						report.Message = "Waiting for uninterrupted backlog and completions"
					case first.Ready > 1:
						report.recordInterval(first, w, node)
					default:
						series.record(&report, first, w, spec.ExclusiveGPU)
					}
				}
			}
			if report.Cost == nil {
				series = costSeries{}
			}
			if err == nil {
				report.At = time.Now().UTC()
				err = a.publishNode(ctx, obj, node, report)
				if err == nil {
					last = report
					if report.Cost != nil || report.Interval != nil {
						pause = 0
					}
				}
			}
		}
		if err != nil {
			log.Printf("%s collector %s: %v", obj.GetName(), node, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}

func (a agent) publishNode(ctx context.Context, obj *unstructured.Unstructured, node string, report nodeReport) error {
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"uid": obj.GetUID()},
		"status":   map[string]any{"nodeSamples": map[string]nodeReport{node: report}},
	})
	if err != nil {
		return err
	}
	_, err = a.consumers.Patch(ctx, obj.GetName(), types.MergePatchType, patch, meta.PatchOptions{}, "status")
	return err
}

func reportsFor(obj *unstructured.Unstructured, s reading, now time.Time) map[string]nodeReport {
	raw, _, _ := unstructured.NestedMap(obj.Object, "status", "nodeSamples")
	valid := map[string]nodeReport{}
	for node, v := range raw {
		var report nodeReport
		if decodeField(v, &report) != nil || report.Scope != scopeFor(obj, s) || now.Sub(report.At) > 2*time.Minute || report.At.After(now.Add(time.Minute)) {
			continue
		}
		valid[node] = report
	}
	return valid
}

type learnedProfile struct {
	Scope  profileScope `json:"scope"`
	Source string       `json:"source"`
	Sample nodeReport   `json:"sample"`
}

func (r nodeReport) hardware() capacity.Node {
	return capacity.Node{Curve: []capacity.Point{{MHz: r.MHz}}, PingMS: r.PingMS}
}

func (p learnedProfile) placement(reports map[string]nodeReport) capacity.PlacementProfile {
	result := capacity.PlacementProfile{Revision: p.Scope.Revision, Batch: p.Scope.Batch, RedisNode: p.Scope.RedisNode, Quota: p.Scope.Quota, Workers: map[string]capacity.Worker{}}
	if p.Sample.Reference == nil {
		return result
	}
	source := p.Sample.hardware()
	for node, r := range reports {
		// Use the clock sampled under load for the source, even after it goes idle.
		if node == p.Source {
			r = p.Sample
		}
		profile, err := p.Sample.Reference.Transfer(source, r.hardware())
		if err != nil {
			continue
		}
		result.ServiceMS = profile.ServiceMS
		result.Workers[node] = profile.Workers[0]
	}
	return result
}

func applyProfile(status map[string]any, obj *unstructured.Unstructured, s reading) {
	reports := reportsFor(obj, s, time.Now())
	defer updateComponents(status, obj, s, reports)
	scope := scopeFor(obj, s)
	var learned learnedProfile
	if raw, ok, _ := unstructured.NestedMap(obj.Object, "status", "learned"); ok {
		if decodeField(raw, &learned) != nil || learned.Scope != scope {
			learned = learnedProfile{}
		}
	}
	status["profileState"] = "WaitingForCollector"
	if len(reports) > 0 {
		status["profileState"] = "WaitingForBusyWorkers"
	}
	if (s.Ready > 1 || reports[s.Nodes].Cost == nil) && applyFleet(status, obj, s, reports) {
		return
	}
	// Accept only measurements completed on this pod. Once learned, the
	// reference remains usable when the scheduler adds or moves replicas.
	if r, ok := reports[s.Nodes]; ok && s.Ready == 1 {
		if r.Message != "" {
			status["profileMessage"] = r.Message
		}
		if r.Cost != nil && r.Identity == s.Identity && r.At.After(learned.Sample.At) {
			learned = learnedProfile{scope, s.Nodes, r}
		}
	}
	// If the first sample arrived just before scale-up, the controller
	// may never have seen it at one replica. It still belongs to this revision.
	if s.Ready > 1 {
		for host, r := range reports {
			if r.Cost != nil && r.Identity != "" && r.At.After(learned.Sample.At) {
				learned = learnedProfile{scope, host, r}
			}
		}
	}
	if learned.Sample.Cost == nil {
		return
	}
	delete(status, "profileMessage")
	status["learned"] = learned
	status["profileSource"] = learned.Source
	status["costPerMessage"] = learned.Sample.Cost
	status["profileState"] = "CostOnly"
	if gpu, _, _ := unstructured.NestedBool(obj.Object, "spec", "exclusiveJetsonGPU"); gpu {
		status["profileMessage"] = "GPU busy cost measured. CPU placement transfer disabled."
		return
	}
	if scope.RedisID == "" {
		status["profileMessage"] = "Shared or external Redis. No isolated service budget."
		return
	}
	profile := learned.placement(reports)
	if len(profile.Workers) == 0 {
		status["profileMessage"] = "Waiting for valid CPU frequency, stream calls and Redis service measurements"
		return
	}
	status["profile"] = profile
	rate, err := profile.Rate(strings.Split(s.Nodes, ","))
	if err != nil {
		status["profileState"] = "Partial"
		status["profileMessage"] = err.Error()
		return
	}
	// A dedicated Redis main thread cannot spend more than its quota.
	status["forecastMsgPerSec"] = math.Min(rate, 1000*profile.Quota/profile.ServiceMS)
	status["profileState"] = "Ready"
}

// Keep component history across pod changes but never across scope changes.
type profileHistory struct {
	Scope      profileScope        `json:"scope"`
	Components capacity.Components `json:"components"`
	EndUS      int64               `json:"endUS"`
	SingleAt   time.Time           `json:"singleAt"`
	Layout     string              `json:"selectedLayout"`
	// Measured holds the rates of placements whose workers were at their limit, by node list.
	Measured map[string]float64 `json:"measured,omitempty"`
	// GPURates holds the learned single-worker throughput (msg/s) per GPU model.
	GPURates  map[string]float64 `json:"gpuRates,omitempty"`
	GPUDirect map[string]bool    `json:"gpuDirect,omitempty"`
}

// maxMeasured bounds the size of the Consumer status.
const maxMeasured = 64

// remember keeps the measured rate of a placement (sorted, comma separated nodes).
func (h *profileHistory) remember(nodes string, rate float64) {
	if _, known := h.Measured[nodes]; !known && len(h.Measured) >= maxMeasured {
		return
	}
	if h.Measured == nil {
		h.Measured = map[string]float64{}
	}
	h.Measured[nodes] = rate
}

// exceeded returns the rate if these workers just did more than was once measured for their placement, else 0.
func (h *profileHistory) exceeded(nodes string, rate float64) float64 {
	if known := h.Measured[nodes]; known > 0 && rate > known {
		return rate
	}
	return 0
}

func updateComponents(status map[string]any, obj *unstructured.Unstructured, s reading, reports map[string]nodeReport) {
	if gpu, _, _ := unstructured.NestedBool(obj.Object, "spec", "exclusiveJetsonGPU"); gpu {
		return
	}
	scope := scopeFor(obj, s)
	h := profileHistory{Scope: scope}
	if raw, ok, _ := unstructured.NestedMap(obj.Object, "status", "profileHistory"); ok {
		var old profileHistory
		if decodeField(raw, &old) == nil && old.Scope == scope {
			h = old
		}
	}
	if f, ok := status["fleetProfile"].(fleetProfile); ok && f.Measurement.EndUS > h.EndUS {
		h.Components.Observe(f.Measurement, s.redisNode, f.Model)
		h.EndUS = f.Measurement.EndUS
	}
	if l, ok := status["learned"].(learnedProfile); ok && l.Sample.At.After(h.SingleAt) && l.Sample.Reference != nil {
		r := l.Sample.Reference
		if r.Acked > 0 {
			p := l.placement(reports)
			h.Components.Observe(capacity.Fleet{Placement: l.Source, Acked: r.Acked, Cycles: r.CPUSeconds * r.MHz * 1e6 / float64(r.Acked), ServiceMS: r.RedisSeconds * 1000 / float64(r.Acked)}, s.redisNode, &p)
			h.SingleAt = l.Sample.At
		}
	}
	if h.EndUS == 0 && h.SingleAt.IsZero() && len(h.Measured) == 0 {
		return
	}
	status["profileHistory"] = &h
	if s.redisID == "" || status["profileState"] == "Fitted" {
		return
	}
	nodes := strings.Split(s.Nodes, ",")
	for _, host := range nodes {
		if _, ok := reports[host]; !ok {
			return
		}
	}
	p, key, err := h.Components.Compose(nodes, s.redisNode)
	if err != nil {
		return
	}
	p.Batch, p.Revision, p.Quota = s.batch, s.Revision, s.quota
	rate, err := p.Rate(nodes)
	if err != nil {
		return
	}
	h.Layout = key
	status["profile"] = p
	status["forecastMsgPerSec"] = math.Min(rate, 1000*p.Quota/p.ServiceMS)
	status["profileState"] = "Ready"
	status["profileSource"] = "Components"
	delete(status, "profileMessage")
}
