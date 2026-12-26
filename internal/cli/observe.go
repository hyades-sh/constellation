package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/arches"
	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/kube"
	"github.com/kemalcanbora/constellation/internal/transfer"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
)

type observer struct {
	forwards                                bool // part of the queue goes to another cluster
	groupBatch                              int
	commandStats                            bool
	localNode                               string
	auto, characterize                      bool
	tools, image, service                   string
	redisDeploy, profiles                   string
	ns, deploy, addr, stream, group, bundle string
	rounds                                  int
}

func newObserveCommand(opts *options) *cobra.Command {
	var o observer
	cmd := &cobra.Command{Use: "observe", Short: "Watch Redis Streams and print ARCHES-Fixed decisions without applying them", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error { return o.run(cmd, opts) }}
	f := cmd.Flags()
	f.StringVar(&o.ns, "namespace", "constellation-test", "Deployment namespace")
	f.StringVar(&o.deploy, "deployment", "testconsumer", "Consumer Deployment")
	f.StringVar(&o.addr, "redis", "127.0.0.1:16379", "Redis address")
	f.StringVar(&o.stream, "stream", "testapp", "Test stream")
	f.StringVar(&o.group, "group", "workers", "Consumer group")
	f.StringVar(&o.bundle, "bundle", "bundles/seed1/bundle.json", "ARCHES bundle")
	f.StringVar(&o.redisDeploy, "redis-deployment", "", "Dedicated Redis deployment serving --redis in the same namespace (enable CPU budget learning)")
	f.StringVar(&o.profiles, "capacity-profiles", "", "JSON worker profiles keyed by batch size")
	f.BoolVar(&o.auto, "auto-profile", false, "Create temporary node probes and use the agent reference on a saturated single pod")
	f.BoolVar(&o.characterize, "characterize", false, "Include the bounded CPU sweep during automatic profiling")
	f.StringVar(&o.tools, "node-tools", "bin", "Directory with <arch>/node-collector and node-characterize Linux binaries")
	f.StringVar(&o.image, "probe-image", "", "Probe image containing Python, redis-py and taskset")
	f.StringVar(&o.service, "redis-service", "redis:6379", "In-cluster endpoint of the same dedicated Redis")
	f.IntVar(&o.groupBatch, "stream-batch", 0, "Known fixed batch size for explicit ACK streams without TestApp counters (requires valid lag, no trims or group resets)")
	f.IntVar(&o.rounds, "rounds", 0, "Number of five-second windows (0 runs continuously)")
	return cmd
}

type reading struct {
	kube.Placement
	cpu, quota                 float64
	reads, acks                int64
	redisID, redisNode         string
	at, redisAt                time.Time
	batch                      int
	added, acked, lag, backlog int64
	ackIncludesForwarded       bool
	forwarded                  int64 // messages sent to another cluster
	age                        float64
}

func (o observer) read(ctx context.Context, k *kube.Client, r *redis.Client) (reading, error) {
	return o.readBroker(ctx, k, redisBroker{r, o})
}

func (o observer) readBroker(ctx context.Context, k *kube.Client, b broker) (reading, error) {
	var s reading
	p, err := k.Placement(ctx, o.ns, o.deploy)
	if err != nil {
		return s, err
	}
	s.Placement = p
	if o.redisDeploy != "" {
		s.quota, s.redisNode, s.redisID, err = k.RedisBudget(ctx, o.ns, o.redisDeploy)
		if err != nil {
			return s, err
		}
	}
	return b.sample(ctx, s)
}

func (b redisBroker) sample(ctx context.Context, s reading) (reading, error) {
	o, r := b.observer, b.Client
	var err error
	// XINFO STREAM embeds first/last payloads. Request group metadata only.
	pipe := r.TxPipeline()
	var clock *redis.TimeCmd
	if o.commandStats && s.Ready > 1 {
		clock = pipe.Time(ctx)
	}
	var length *redis.IntCmd
	if o.groupBatch == 0 {
		length = pipe.XLen(ctx, o.stream)
	}
	groups := pipe.XInfoGroups(ctx, o.stream)
	var left *redis.SliceCmd
	if o.forwards {
		left = pipe.HMGet(ctx, transfer.ForwardedKey(o.stream), "forwarded")
	}
	var ack, batch *redis.StringCmd
	if o.groupBatch == 0 {
		ack = pipe.HGet(ctx, o.stream+":metrics", "acked")
		batch = pipe.HGet(ctx, o.stream+":control", "batch_size")
	}

	var cpu, stats *redis.StringCmd
	if o.redisDeploy != "" {
		cpu = pipe.Info(ctx, "cpu")
		if o.commandStats {
			stats = pipe.Info(ctx, "commandstats")
		}
	}
	if _, err = pipe.Exec(ctx); err != nil {
		return s, fmt.Errorf("read stream counters: %w", err)
	}
	s.at = time.Now()
	if left != nil {
		if v, ok := left.Val()[0].(string); ok {
			if s.forwarded, err = strconv.ParseInt(v, 10, 64); err != nil {
				return s, fmt.Errorf("forwarded messages: %w", err)
			}
		}
	}
	if clock != nil {
		s.redisAt = clock.Val().UTC()
	}
	if stats != nil {
		s.reads, s.acks, err = streamCalls(stats.Val())
		if err != nil {
			return s, err
		}
	}
	if cpu != nil {
		s.cpu, err = mainThreadCPU(cpu.Val())
		if err != nil {
			return s, err
		}
	}
	if o.groupBatch != 0 {
		s.batch = o.groupBatch

		for _, g := range groups.Val() {
			if g.Name != o.group {
				continue
			}
			s.added = g.EntriesRead + g.Lag
			v, ok := (capacity.GroupCounter{Added: s.added, Lag: &g.Lag, Pending: g.Pending}).Completed()
			if !ok {
				return s, fmt.Errorf("cannot infer acknowledgments for group %q: unknown or inconsistent lag", g.Name)
			}
			// The group's counters include what the router took and acknowledged.
			s.acked, s.lag, s.backlog = v-s.forwarded, g.Lag, g.Lag+g.Pending
			return s, nil
		}
		return s, fmt.Errorf("missing group %q", o.group)
	}
	s.acked, err = ack.Int64()
	if err != nil {
		return s, err
	}
	s.batch, err = batch.Int()
	if err != nil || !slices.Contains(arches.BatchSizes, s.batch) {
		return s, fmt.Errorf("invalid batch %q", batch.Val())
	}
	// TestApp and the router atomically delete each ACKed message.
	s.added = s.acked + s.forwarded + length.Val()
	for _, g := range groups.Val() {
		// Redis can report unknown lag during concurrent deletions. Only testapp
		// with one group and atomic XACK + XDEL supports this fallback.
		if g.Name == o.group && g.Lag < 0 && len(groups.Val()) == 1 {
			g.Lag = max(int64(0), length.Val()-g.Pending)
		}
		if g.Name == o.group && g.Lag >= 0 {
			s.lag = g.Lag
			s.backlog = g.Lag + g.Pending
			return s, nil
		}
	}
	return s, fmt.Errorf("missing group %q or unknown lag", o.group)
}

func mainThreadCPU(info string) (float64, error) {
	values := map[string]float64{}
	for _, line := range strings.Split(info, "\n") {
		key, raw, _ := strings.Cut(strings.TrimSpace(line), ":")
		if key != "used_cpu_user_main_thread" && key != "used_cpu_sys_main_thread" {
			continue
		}
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, fmt.Errorf("invalid Redis CPU counter %s", key)
		}
		values[key] = v
	}
	if len(values) != 2 {
		return 0, fmt.Errorf("missing Redis main thread CPU counters")
	}
	return values["used_cpu_user_main_thread"] + values["used_cpu_sys_main_thread"], nil
}

// busyWait is the least queue that counts as steady work: messages for this long at the current rate.
// It is longer than the groups in which producers usually write.
const busyWait = 100 * time.Millisecond

// busy reports whether the workers are at their limit: another full batch waits for each of them, and
// at least busyWait of work since the reading before. One waiting message is no proof, workers that keep
// up see that all the time. Measuring them then would take the arrival rate for their capacity.
func (s reading) busy(prev reading) bool {
	need := float64(s.Ready * s.batch)
	if dt := s.at.Sub(prev.at).Seconds(); dt > 0 {
		need = max(need, float64(s.acked-prev.acked)/dt*busyWait.Seconds())
	}
	return s.lag > 0 && float64(s.lag) >= need
}

func windowMetrics(samples []reading) (arches.Metrics, bool) {
	first, last := samples[0], samples[len(samples)-1]
	dt := last.at.Sub(first.at).Seconds()
	if dt < 4 || dt > 6 {
		return arches.Metrics{}, false
	}
	m := arches.Metrics{ReadyPods: last.Ready, DesiredPods: last.Desired, BatchSize: last.batch, OldestAgeMS: last.age, Backlog: float64(last.backlog),
		// What left is done elsewhere: ARCHES must not size this cluster for it.
		IncomingMsgS: max(0, float64(last.added-last.forwarded-first.added+first.forwarded)/dt), CompletedMsgS: float64(last.acked-first.acked) / dt, Saturated: true}
	if last.ackIncludesForwarded {
		// Management counters refresh asynchronously. Subtract the router's ACKs
		// over the complete window, never from individual one-second readings.
		m.CompletedMsgS = max(0, m.CompletedMsgS-float64(last.forwarded-first.forwarded)/dt)
	}
	prev := first
	for _, s := range samples {
		if s.redisID != first.redisID || s.quota != first.quota || s.cpu < prev.cpu || !s.Stable || s.Placement != first.Placement || s.batch != first.batch || s.at.Sub(prev.at) > 2*time.Second || s.acked < prev.acked || s.added < prev.added {
			return arches.Metrics{}, false
		}
		m.Saturated = m.Saturated && s.busy(prev)
		prev = s
	}
	if last.redisID != "" {
		nodes := slices.Compact(strings.Split(last.Nodes, ","))
		m.Redis = &capacity.Window{Seconds: dt, CPUSeconds: last.cpu - first.cpu, Acked: last.acked - first.acked, Quota: last.quota, Scope: last.redisID + "@" + strings.Join(nodes, ",")}
	}
	return m, true
}

func (o observer) run(cmd *cobra.Command, opts *options) error {
	if o.groupBatch != 0 && !slices.Contains(arches.BatchSizes, o.groupBatch) {
		return fmt.Errorf("--stream-batch must be one of %v", arches.BatchSizes)
	}
	if o.characterize && !o.auto {
		return fmt.Errorf("--characterize requires --auto-profile")
	}
	if o.auto && (o.redisDeploy == "" || o.image == "" || o.profiles != "") {
		return fmt.Errorf("--auto-profile requires --probe-image and --redis-deployment, and excludes --capacity-profiles")
	}
	if o.rounds < 0 {
		return fmt.Errorf("rounds must be nonnegative")
	}
	b, err := arches.LoadBundle(o.bundle)
	if err != nil {
		return err
	}
	cfg := arches.Options{Policy: arches.PolicyFixed, FixedBatch: o.groupBatch}
	if o.profiles != "" {
		raw, err := os.ReadFile(o.profiles)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &cfg.Profiles); err != nil {
			return fmt.Errorf("capacity profiles: %w", err)
		}
	}
	a, err := arches.NewOnline(b, cfg)
	if err != nil {
		return err
	}
	k, err := kube.Connect(opts.kubeconfig, opts.kubeContext)
	if err != nil {
		return err
	}
	r := redis.NewClient(&redis.Options{Addr: o.addr})
	defer r.Close()
	ctx := cmd.Context()
	var nodes map[string]capacity.Node
	profiles := map[int]map[string]capacity.Profile{}
	prober := probes{opts: opts, ns: o.ns, image: o.image, dir: o.tools, redis: o.service, active: o.characterize}
	if o.auto {
		cmd.Println("collecting node profiles")
		nodes, err = prober.discover(ctx)
		if err != nil {
			return err
		}
		cmd.Printf("hardware profiles ready: %d nodes\n", len(nodes))
	}
	last, err := o.read(ctx, k, r)
	if err != nil {
		return err
	}
	if o.groupBatch != 0 {
		cmd.Println("estimated group completions; oldest age unavailable, suggestions are diagnostic only")
	}
	cmd.Printf("context=%s read-only ARCHES-Fixed\n", k.Context)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var tracker contributionTracker
	redisID := last.redisID
	placement := ""
	for round := 0; o.rounds == 0 || round < o.rounds; round++ {
		samples := []reading{last}
		for range 5 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tick.C:
			}
			last, err = o.read(ctx, k, r)
			if err != nil {
				return err
			}
			samples = append(samples, last)
		}
		tracker.checkContinuity(samples)
		m, ok := windowMetrics(samples)
		if !ok {
			cmd.Println("skipped: unstable placement, batch, counters or timing")
			continue
		}
		if result := tracker.record(last, m.Saturated, m.CompletedMsgS); result != "" {
			cmd.Println(result)
		}
		if o.auto {
			if last.redisID != redisID {
				return fmt.Errorf("Redis changed during profiling; refresh node measurements")
			}
			if profiles[m.BatchSize] == nil && m.ReadyPods == 1 && m.Saturated {
				before := last
				ref, e := prober.reference(ctx, o.deploy, o.stream, o.group, before)
				if e != nil {
					return e
				}
				last, err = o.read(ctx, k, r)
				if err != nil {
					return err
				}
				tick.Reset(time.Second)
				if last.Placement != before.Placement || last.redisID != redisID || last.batch != before.batch || last.quota != before.quota || ref == nil {
					cmd.Println("skipped: unstable reference interval")
					continue
				}
				profiles[m.BatchSize], err = profileNodes(cmd.OutOrStdout(), nodes, last.Nodes, m.BatchSize, *ref)
				if err != nil {
					return err
				}
				placement = ""
			}
			if last.Nodes != placement {
				if err = install(a, profiles, last.Nodes); err != nil {
					return err
				}
				placement = last.Nodes
			}
		}
		d, err := a.Decide(m)
		if err != nil {
			return err
		}
		capText := "unknown"
		if v, ok := a.EstimatedCapacity(m.BatchSize, m.ReadyPods); ok {
			capText = fmt.Sprintf("%.1f", v)
		}
		if next := m.ReadyPods + 1; next <= b.MaxPods {
			if v, ok := a.ForecastCapacity(m.BatchSize, next); ok {
				cmd.Printf("forecast pods=%d batch=%d capacity=%.1f msg/s\n", next, m.BatchSize, v)
			}
		}
		cmd.Printf("nodes=%s pods=%d batch=%d in=%.1f ack=%.1f backlog=%d saturated=%t capacity=%s msg/s -> suggested pods=%d batch=%d\n", last.Nodes, m.ReadyPods, m.BatchSize, m.IncomingMsgS, m.CompletedMsgS, last.backlog, m.Saturated, capText, d.Pods, d.BatchSize)
	}
	return nil
}
