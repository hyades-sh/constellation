package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/kube"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
)

func counter(path string) (float64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	return float64(n), err
}

// Pod CPU usage in nanoseconds. Both systemd and cgroupfs layouts are
// supported. A DaemonSet mounts the host hierarchy read-only.
func cpuCounter(uid string) (string, error) {
	root := os.Getenv("CGROUP_ROOT")
	if root == "" {
		root = "/sys/fs/cgroup"
	}
	return findCPUCounter(root, uid)
}

func findCPUCounter(root, uid string) (string, error) {
	if uid == "" || strings.Trim(uid, "0123456789abcdefABCDEF-") != "" {
		return "", fmt.Errorf("invalid pod UID")
	}
	id := strings.ReplaceAll(uid, "-", "_")
	for _, q := range []string{"", "burstable", "besteffort"} {
		prefix, dir := "kubepods", "kubepods.slice"
		if q != "" {
			prefix += "-" + q
			dir = filepath.Join(dir, prefix+".slice")
		}
		for _, pod := range []string{filepath.Join(dir, prefix+"-pod"+id+".slice"), filepath.Join("kubepods", q, "pod"+uid)} {
			for _, controller := range []string{"", "cpuacct", "cpu,cpuacct", "cpuacct,cpu"} {
				file := "cpuacct.usage"
				if controller == "" {
					file = "cpu.stat"
				}
				path := filepath.Join(root, controller, pod, file)
				if _, err := os.Stat(path); err == nil {
					return path, nil
				}
			}
		}
	}
	return "", fmt.Errorf("pod CPU counter unavailable")
}

func cpuNanos(path string) (float64, error) {
	if filepath.Base(path) != "cpu.stat" {
		return counter(path)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "usage_usec" {
			n, e := strconv.ParseUint(fields[1], 10, 64)
			return float64(n) * 1000, e
		}
	}
	return 0, fmt.Errorf("missing usage_usec")
}

type costWindow struct {
	reference  capacity.Reference
	redisEnd   time.Time
	gpuSeconds float64
	Count      *capacity.CountEstimate `json:"count_forecast,omitempty"`
	slices     []capacity.CostSlice
	Baseline   *capacity.Cost `json:"baseline,omitempty"`
	Change     bool           `json:"change"`
	Start      time.Time      `json:"start"`
	ACK        int64          `json:"acked"`
	Actual     capacity.Cost  `json:"actual"`
	Forecast   *capacity.Cost `json:"forecast,omitempty"`
	MHz        float64        `json:"node_mhz"`
}

const (
	defaultCostHalfLife = 2.0
	defaultCostSigma    = 3.0
)

func newCostCommand(opts *options) *cobra.Command {
	var o observer
	var gpu bool
	var target int64
	var limit int
	var half, sigma float64
	cmd := &cobra.Command{Use: "cost", Short: "Learn per-ACK costs on a local Jetson worker from counters only", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		if target < 0 || limit < 1 || o.ns == "" || o.deploy == "" || o.group == "" || o.stream == "" || o.addr == "" || o.rounds < 0 || o.groupBatch < 0 || !(half > 0) || !(sigma > 0) {
			return fmt.Errorf("provide namespace, deployment, stream, group, Redis and valid window parameters")
		}
		host, err := os.Hostname()
		if err != nil {
			return err
		}
		o.localNode = host
		k, err := kube.Connect(opts.kubeconfig, opts.kubeContext)
		if err != nil {
			return err
		}
		r := redis.NewClient(&redis.Options{Addr: o.addr, Username: os.Getenv("COST_REDIS_USER"), Password: os.Getenv("COST_REDIS_PASSWORD")})
		defer r.Close()
		ctx := cmd.Context()
		enc := json.NewEncoder(cmd.OutOrStdout())
		var learner capacity.AdaptiveCost
		var baseline capacity.CostRLS
		var prior reading
		var history capacity.CountWindow
		for n := 0; o.rounds == 0 || n < o.rounds; {
			s, err := o.read(ctx, k, r)
			if err != nil {
				return err
			}
			if !s.Stable || len(s.LocalUIDs(host)) != s.Ready {
				return fmt.Errorf("local diagnostics require all ready pods on %s, use the DaemonSet for distributed placements", host)
			}
			if prior.Placement != s.Placement || prior.batch != s.batch || s.acked < prior.acked {
				history = capacity.CountWindow{}
				learner = capacity.AdaptiveCost{}
				baseline = capacity.CostRLS{}
			}
			prior = s
			if s.lag <= 0 {
				history = capacity.CountWindow{}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
				continue
			}
			count := history.Estimate(target)
			pred, known := learner.Predict()
			base, _ := baseline.Predict()
			w, ok, err := measureCost(ctx, o, k, r, s, gpu, target > 0)
			if err != nil {
				return err
			}
			if !ok {
				history = capacity.CountWindow{}
				continue
			}
			w.Count = count
			for _, sample := range w.slices {
				history.Add(sample, limit)
			}
			if known {
				w.Baseline = &base
				w.Forecast = &pred
			}
			w.Change, ok = learner.Observe(w.Actual, w.ACK, half, sigma)
			if !ok || !baseline.Update(w.Actual, half) {
				return fmt.Errorf("invalid resource counters")
			}
			if err = enc.Encode(w); err != nil {
				return err
			}
			n++
		}
		return nil
	}}
	f := cmd.Flags()
	f.StringVar(&o.ns, "namespace", "", "Target namespace")
	f.StringVar(&o.deploy, "deployment", "", "Deployment with all pods on this host")
	f.StringVar(&o.group, "group", "", "Stream consumer group")
	f.StringVar(&o.addr, "redis", "", "Redis host:port")
	f.StringVar(&o.stream, "stream", "", "Stream name")
	f.IntVar(&o.groupBatch, "stream-batch", 1, "Fixed batch for explicit ACK consumers, zero for legacy atomic-delete counters")
	f.IntVar(&o.rounds, "rounds", 0, "Accepted 10-second windows, zero for continuous")
	f.Int64Var(&target, "target-acks", 0, "Enable rolling ACK forecast with this completion target (0 disables)")
	f.IntVar(&limit, "max-window-seconds", 30, "Maximum number of one-second samples in the rolling forecast")
	f.BoolVar(&gpu, "gpu", false, "Integrate exclusive Jetson GPU load")
	f.Float64Var(&sigma, "change-sigma", defaultCostSigma, "Joint CPU and cycle shift threshold in sample standard deviations")
	f.Float64Var(&half, "half-life", defaultCostHalfLife, "Forgetting half-life in accepted windows")
	return cmd
}

func measureCost(ctx context.Context, o observer, k *kube.Client, r *redis.Client, first reading, gpu, rolling bool) (costWindow, bool, error) {
	w := costWindow{Start: first.at}
	ids := first.LocalUIDs(o.localNode)
	if len(ids) == 0 {
		return w, false, fmt.Errorf("no local worker")
	}
	var paths []string
	for _, uid := range ids {
		path, e := cpuCounter(uid)
		if e != nil {
			return w, false, e
		}
		paths = append(paths, path)
	}
	readCPU := func() (float64, error) {
		total := 0.
		for _, path := range paths {
			n, e := cpuNanos(path)
			if e != nil {
				return 0, e
			}
			total += n
		}
		return total, nil
	}
	cpu, err := readCPU()
	if err != nil {
		return w, false, err
	}
	policies, _ := filepath.Glob("/sys/devices/system/cpu/cpufreq/policy*/scaling_cur_freq")
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var busy, priorBusy float64
	priorCPU := cpu
	prev := first
	last := first.at
	var frequencies int
	for step := 1; step <= 100; step++ {
		select {
		case <-ctx.Done():
			return w, false, ctx.Err()
		case <-tick.C:
		}
		now := time.Now()
		if gpu {
			load, err := counter("/sys/devices/gpu.0/load")
			if err != nil {
				return w, false, err
			}
			if load > 1000 {
				return w, false, fmt.Errorf("unexpected GPU load %v", load)
			}
			busy += now.Sub(last).Seconds() * load / 1000
		}
		last = now
		for _, p := range policies {
			v, e := counter(p)
			if e == nil {
				w.MHz += v / 1000
				frequencies++
			}
		}
		if step%10 != 0 {
			continue
		}
		s, err := o.read(ctx, k, r)
		if err != nil {
			return w, false, err
		}
		if s.redisID != first.redisID || s.redisNode != first.redisNode || s.quota != first.quota || s.cpu < prev.cpu || s.reads < prev.reads || s.acks < prev.acks || s.Placement != first.Placement || s.batch != first.batch || s.acked < prev.acked || s.added < prev.added || !s.busy(prev) || s.at.Sub(prev.at) > 2*time.Second {
			return w, false, nil
		}
		if rolling {
			nowCPU, e := readCPU()
			if e != nil {
				return w, false, e
			}
			if nowCPU < priorCPU {
				return w, false, nil
			}
			w.slices = append(w.slices, capacity.CostSlice{ACK: s.acked - prev.acked, ElapsedMS: s.at.Sub(prev.at).Seconds() * 1000, CPU: (nowCPU - priorCPU) * 1e-6, GPU: (busy - priorBusy) * 1000})
			priorCPU, priorBusy = nowCPU, busy
		}
		prev = s
	}
	end := priorCPU
	if !rolling {
		end, err = readCPU()
	}
	if err != nil {
		return w, false, err
	}
	w.ACK = prev.acked - first.acked
	if w.ACK <= 0 || end < cpu || (end == cpu && first.Ready == 1) {
		return w, false, nil
	}
	if frequencies > 0 {
		w.MHz /= float64(frequencies)
	}
	ms := 1000 / float64(w.ACK)
	w.Actual = capacity.Cost{CycleMS: prev.at.Sub(first.at).Seconds() * ms, CPUMS: (end - cpu) * 1e-9 * ms, GPUMS: busy * ms}
	w.redisEnd = prev.redisAt
	w.gpuSeconds = busy
	w.reference = capacity.Reference{Batch: first.batch, Seconds: prev.at.Sub(first.at).Seconds(), CPUSeconds: (end - cpu) * 1e-9, MHz: w.MHz, RedisSeconds: prev.cpu - first.cpu, Acked: w.ACK, Calls: prev.reads - first.reads + prev.acks - first.acks}
	return w, true, nil
}
