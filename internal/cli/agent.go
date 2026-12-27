package cli

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/kemalcanbora/constellation/internal/arches"
	"github.com/kemalcanbora/constellation/internal/capacity"
	hubpb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
	"github.com/kemalcanbora/constellation/internal/kube"
	"github.com/kemalcanbora/constellation/internal/transfer"
	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/json"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type agent struct {
	consumers  dynamic.ResourceInterface
	cluster    *kube.Client
	bundle     *arches.Bundle
	streams    *streamSet // read by the Consumers of this namespace
	peers      *peers
	hub        *hubLink // nil: this cluster works alone
	startLimit time.Duration
}

func newAgentCommand(opts *options) *cobra.Command {
	cmd := agentCommand(false)
	cmd.AddCommand(agentCommand(true), newCostCommand(opts))
	return cmd
}

func agentCommand(profiler bool) *cobra.Command {
	cmd := &cobra.Command{Use: "agent", Short: "Observe Consumers in this pod's namespace", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		ns := os.Getenv("POD_NAMESPACE")
		if ns == "" {
			return fmt.Errorf("POD_NAMESPACE is required")
		}
		cfg, err := rest.InClusterConfig()
		if err != nil {
			return err
		}
		cfg.Timeout = 10 * time.Second
		// Every Consumer reads its pods each second. The default of 5 requests/s delays the samples
		// and leaves none for placing workers.
		cfg.QPS, cfg.Burst = 100, 200
		cs, err := kubernetes.NewForConfig(cfg)
		if err != nil {
			return err
		}
		dc, err := dynamic.NewForConfig(cfg)
		if err != nil {
			return err
		}
		b, err := arches.LoadBundle("bundles/seed1/bundle.json")
		if err != nil {
			return err
		}
		resource := schema.GroupVersionResource{Group: "constellation.io", Version: "v1alpha1", Resource: "consumers"}
		w, err := newWire()
		if err != nil {
			return err
		}
		startLimit, err := parseStartLimit(os.Getenv("START_LIMIT"))
		if err != nil {
			return err
		}
		a := agent{dc.Resource(resource).Namespace(ns), kube.NewClient(cs), b, &streamSet{}, &peers{wire: *w}, nil, startLimit}
		ctx, cancel := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		node := ""
		if profiler {
			node = os.Getenv("NODE_NAME")
			if node == "" {
				return fmt.Errorf("NODE_NAME is required")
			}
			go serveNodeLoad(ctx, node)
		}
		rabbitReceive := os.Getenv("RECEIVE_RABBITMQ") == "true"
		if addr := os.Getenv("RECEIVE_REDIS"); (addr != "" || rabbitReceive) && !profiler {
			if err := a.receive(ctx, addr); err != nil {
				return err
			}
		}
		if addr := os.Getenv("HUB"); addr != "" && !profiler {
			name := os.Getenv("CLUSTER")
			if err := validateClusterName(name); err != nil {
				return fmt.Errorf("CLUSTER: %w", err)
			}
			if a.hub, err = newHubLink(addr, name, os.Getenv("ADDRESS"), a.peers); err != nil {
				return err
			}
			a.hub.staleAfter = a.startLimit + 30*time.Second
			if queue := os.Getenv("RECEIVE_REDIS"); os.Getenv("INSTALL_APPS") == "true" && queue != "" {
				a.hub.installer = &installer{a: a, ns: ns, queue: queue, idle: idleLimit, startLimit: a.startLimit, registry: os.Getenv("IMAGE_REGISTRY"), copies: map[string]*installed{},
					redis: redis.NewClient(&redis.Options{Addr: queue, ContextTimeoutEnabled: true})}
				log.Printf("installing applications of other clusters when the hub needs them here")
			}
			if os.Getenv("LEAVING") == "true" {
				// Without an address the hub sends no more work here. What came already is still done.
				a.hub.address = ""
				if a.hub.installer != nil {
					a.hub.installer.idle = leavingLimit
				}
				log.Printf("leaving: no more work from other clusters")
			} else if secret := os.Getenv("NETWORK_SECRET"); secret != "" && (os.Getenv("RECEIVE_REDIS") != "" || rabbitReceive) {
				go a.findAddress(ctx, ns, secret)
			}
			go a.hub.lookAtNodes(ctx, a.cluster, ns)
			go a.hub.run(ctx)
		}
		log.Printf("Observe agent in %s, collector node=%q", ns, node)
		return a.run(ctx, node)
	}}
	if profiler {
		cmd.Use = "profile"
		cmd.Short = "Collect passive per-node profiles for Consumers in this namespace"
	}
	return cmd
}

// findAddress tells the hub where other clusters reach this agent, as soon as the network next to it is up.
func (a agent) findAddress(ctx context.Context, ns, secret string) {
	problem := ""
	for ctx.Err() == nil {
		data, err := a.cluster.Secret(ctx, ns, secret)
		if ip := networkIP(data); ip != "" {
			a.hub.setAddress(net.JoinHostPort(ip, strings.TrimPrefix(receiveAddress, ":")))
			return
		}
		text := "waiting for an address in the network between the clusters"
		if err != nil {
			text = err.Error()
		}
		if text != problem {
			problem = text
			log.Print(text)
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

func (a agent) run(ctx context.Context, node string) error {
	type worker struct {
		key    string
		stop   context.CancelFunc
		router *router // nil: nothing leaves
	}
	running := map[string]worker{}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		list, err := a.consumers.List(ctx, meta.ListOptions{})
		if err != nil {
			log.Printf("list Consumers: %v", err)
		} else {
			next := map[string]worker{}
			a.streams.update(list.Items)
			for i := range list.Items {
				obj := &list.Items[i]
				if obj.GetDeletionTimestamp() != nil {
					continue
				}
				name := obj.GetName()
				key := fmt.Sprintf("%s/%d", obj.GetUID(), obj.GetGeneration())
				w, ok := running[name]
				if !ok || w.key != key {
					if ok {
						w.stop()
					}
					child, cancel := context.WithCancel(ctx)
					w = worker{key: key, stop: cancel}
					if node == "" {
						if a.hub != nil && ok {
							a.hub.forget(name)
						}
						w.router = a.route(child, obj)
						go a.observe(child, obj, w.router)
					} else {
						go a.collect(child, obj, node)
					}
				}
				if to, _, _ := unstructured.NestedString(obj.Object, "spec", "forward", "address"); a.hub == nil && w.router != nil && to != "" {
					w.router.set(map[string]float64{to: forwardRate(obj)})
				}
				if a.hub != nil {
					kind, _, _ := unstructured.NestedString(obj.Object, "spec", "queue", "type")
					if (queueSpec{Type: kind}).redis() {
						a.hub.offer(name, a.template(ctx, obj))
					} else {
						a.hub.offer(name, nil)
					}
				}
				next[name] = w
			}
			for name, w := range running {
				if _, ok := next[name]; !ok {
					w.stop()
					if a.hub != nil {
						a.hub.forget(name)
					}
				}
			}
			running = next
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

type consumerSpec struct {
	Deployment   string      `json:"deployment"`
	Metrics      string      `json:"metrics"`
	ExclusiveGPU bool        `json:"exclusiveJetsonGPU"`
	Mode         string      `json:"mode"`
	SLO          string      `json:"slo"`
	BatchSize    int         `json:"batchSize"`
	MinReplicas  int         `json:"minReplicas"`
	MaxReplicas  int         `json:"maxReplicas"`
	Remote       *remoteSpec `json:"remote"`
	Forward      struct {
		Address string `json:"address"` // host:port of the target cluster's agent
	} `json:"forward"`
	Queue queueSpec `json:"queue"`
}

type savedCapacity struct {
	Revision string            `json:"revision"`
	Model    arches.Checkpoint `json:"model"`
}

func decodeField(v, dst any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, dst)
}

// foreign reports whether the Consumer works on messages of another cluster. They are never sent on.
func (spec consumerSpec) foreign() bool {
	return spec.Queue.SourceApp != "" || strings.HasPrefix(spec.Queue.Stream, transfer.StreamPrefix)
}

// app names the application: the Consumer in its home cluster, as namespace/name.
func (spec consumerSpec) app(obj *unstructured.Unstructured) string {
	if spec.Queue.SourceApp != "" {
		return spec.Queue.SourceApp
	}
	if spec.foreign() {
		return strings.TrimPrefix(spec.Queue.Stream, transfer.StreamPrefix)
	}
	return obj.GetNamespace() + "/" + obj.GetName()
}

// Only old lab manifests omit batchSize and use external atomic counters.
// Stream Consumers always use group metadata and their configured batch.
func (spec consumerSpec) observer(namespace string) (observer, error) {
	if spec.Mode != "Observe" && spec.Mode != "Auto" || spec.BatchSize == 0 && (spec.Metrics == "" || spec.Metrics == "Stream") {
		return observer{}, fmt.Errorf("the Consumer needs mode Observe or Auto and a fixed batchSize for stream metrics")
	}
	q := spec.Queue
	if !q.redis() {
		if q.Type != "rabbitmq" {
			return observer{}, fmt.Errorf("unknown queue type %q", q.Type)
		}
		if spec.BatchSize <= 0 || spec.Metrics == "TestApp" || q.Name == "" || q.SecretRef == "" || q.Address == "" || q.Stream != "" || q.Group != "" || q.DedicatedDeployment != "" || spec.Remote != nil {
			return observer{}, fmt.Errorf("RabbitMQ requires address, name, secretRef and fixed batchSize; Redis settings, TestApp and remote are unsupported")
		}
		if (spec.Forward.Address != "" || q.SourceApp != "") && q.AMQPAddress == "" {
			return observer{}, fmt.Errorf("RabbitMQ transfer requires queue.amqpAddress")
		}
		if q.SourceApp != "" && (spec.Forward.Address != "" || strings.Count(q.SourceApp, "/") != 1 || strings.HasPrefix(q.SourceApp, "/") || strings.HasSuffix(q.SourceApp, "/")) {
			return observer{}, fmt.Errorf("sourceApp must be namespace/name and cannot be forwarded again")
		}
		return observer{ns: namespace, deploy: spec.Deployment, groupBatch: spec.BatchSize, forwards: q.AMQPAddress != "" && !spec.foreign()}, nil
	}
	return observer{ns: namespace, deploy: spec.Deployment, addr: q.Address, stream: q.Stream, group: q.Group, redisDeploy: q.DedicatedDeployment, groupBatch: spec.BatchSize, forwards: !spec.foreign()}, nil
}

// fitEvery limits how often the agent lists the cluster's nodes and pods per Consumer.
const fitEvery = 30 * time.Second

func (a agent) observe(ctx context.Context, obj *unstructured.Unstructured, route *router) {
	var spec consumerSpec
	name := obj.GetName()
	var saved *savedCapacity
	oldGen, _, _ := unstructured.NestedInt64(obj.Object, "status", "observedGeneration")
	if oldGen == obj.GetGeneration() {
		if cp, ok, _ := unstructured.NestedMap(obj.Object, "status", "checkpoint"); ok {
			_ = decodeField(cp, &saved)
		}
	}
	var lastKey string
	var lastWrite time.Time
	var auto *scaler // nil in Observe mode, which never writes to the workload
	publish := func(status map[string]any) {
		if auto != nil {
			status["lastScale"] = auto.last
		}
		_, known := status["capacityMsgPerSec"]
		key := fmt.Sprint(status["phase"], status["message"], status["readyReplicas"], status["recommendedReplicas"], status["recommendationSource"], status["archesReplicas"], status["lastScale"], status["batchSize"], status["recommendedBatch"], status["saturated"], known, status["placement"], status["forecastMsgPerSec"] != nil, status["profileState"], status["profileSource"], status["profileMessage"])
		if h, ok := status["profileHistory"].(*profileHistory); ok {
			key += fmt.Sprint(h.EndUS, h.SingleAt, len(h.Measured))
		}
		if n, ok := status["nextWorker"].(nextWorker); ok {
			key += n.key()
		}
		if key == lastKey && time.Since(lastWrite) < time.Minute {
			return
		}
		latest, err := a.consumers.Get(ctx, name, meta.GetOptions{})
		if err == nil {
			if latest.GetUID() != obj.GetUID() || latest.GetGeneration() != obj.GetGeneration() {
				return
			}
			status["observedGeneration"] = obj.GetGeneration()
			status["lastUpdated"] = time.Now().UTC().Format(time.RFC3339)
			if saved != nil {
				status["checkpoint"] = saved
			}
			var encoded map[string]any
			if err = decodeField(status, &encoded); err == nil {
				// Retain the collectors' independently patched node reports.
				if spec.Queue.DedicatedPod != "" {
					if report, ok, _ := unstructured.NestedMap(latest.Object, "status", "brokerCPU"); ok {
						encoded["brokerCPU"] = report
					}
				}
				if reports, ok, _ := unstructured.NestedMap(latest.Object, "status", "nodeSamples"); ok {
					encoded["nodeSamples"] = reports
				}
				// Scaling and transient read failures publish no active
				// forecast. Preserve the reference for revalidation.
				if encoded["profileState"] == nil || encoded["profileState"] == "WaitingForSamples" {
					for _, field := range []string{"learned", "fleetProfile", "profileHistory"} {
						if previous, ok, _ := unstructured.NestedMap(latest.Object, "status", field); ok {
							encoded[field] = previous
						}
					}
				}
				latest.Object["status"] = encoded
				_, err = a.consumers.UpdateStatus(ctx, latest, meta.UpdateOptions{})
			}
		}
		if err != nil {
			log.Printf("%s status: %v", name, err)
			return
		}
		lastKey, lastWrite = key, time.Now()
	}
	problem, problemAt := "", time.Time{}
	fail := func(err error) {
		// Single failed readings are normal while workers change. The hub knows nothing of an application that
		// cannot be read, so say it where people look.
		if text := err.Error(); text != problem {
			problem, problemAt = text, time.Now()
		} else if !problemAt.IsZero() && time.Since(problemAt) > 10*time.Second {
			log.Printf("%s cannot be measured: %s", name, text)
			problemAt = time.Time{}
		}
		publish(map[string]any{"phase": "Error", "message": err.Error()})
	}
	if err := decodeField(obj.Object["spec"], &spec); err != nil {
		fail(err)
		return
	}
	slo, err := time.ParseDuration(spec.SLO)
	if err != nil || spec.MinReplicas < 1 || spec.MinReplicas > spec.MaxReplicas {
		fail(fmt.Errorf("unsupported Consumer configuration"))
		return
	}
	o, err := spec.observer(obj.GetNamespace())
	if err != nil {
		fail(err)
		return
	}
	b, err := a.openBroker(ctx, o, spec.Queue)
	if err != nil {
		fail(err)
		return
	}
	defer b.Close()
	clustered := spec.Queue.redis() || spec.Queue.AMQPAddress != ""
	if rabbit, ok := b.(*rabbitBroker); ok && spec.foreign() {
		if os.Getenv("RECEIVE_RABBITMQ") != "true" {
			fail(fmt.Errorf("sourceApp requires RECEIVE_RABBITMQ=true"))
			return
		}
		unregister := a.streams.rabbit.Register(spec.app(obj), rabbit.queue)
		defer unregister()
	}
	if o.forwards && !spec.Queue.redis() && (a.hub != nil || spec.Forward.Address != "") && route == nil {
		fail(fmt.Errorf("RabbitMQ router unavailable"))
		return
	}
	var model *arches.Arches
	var revision string
	var samples []reading
	// Capacity is learned from completion intervals on every 1 s tick,
	// keyed by the exact current pods, nodes, Redis and batch.
	tracker := newRateTracker(0.1)
	var fit kube.WorkerFit
	var fitErr error
	var fitAt time.Time
	var fitIdentity string
	lookForRoom := func(s reading) {
		if s.Identity == fitIdentity && time.Since(fitAt) < fitEvery {
			return
		}
		// Must stay short: sampling runs in this loop and tolerates gaps up to 2 s.
		fitCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		fit, fitErr = a.cluster.WorkerFit(fitCtx, obj.GetNamespace(), spec.Deployment)
		fitIdentity, fitAt = s.Identity, time.Now()
	}
	var demand demandWindow
	if spec.Mode == "Auto" {
		auto = &scaler{cluster: a.cluster, ns: obj.GetNamespace(), deployment: spec.Deployment, min: spec.MinReplicas, startLimit: a.startLimit}
		auto.last, _, _ = unstructured.NestedString(obj.Object, "status", "lastScale")
	}
	settled := false // the last reading was stable
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		var autoErr error
		if auto != nil && !settled {
			autoErr = auto.place(ctx)
		}
		s, err := o.readBroker(ctx, a.cluster, b)
		settled = err == nil && s.Stable
		if err != nil {
			samples = nil
			tracker.pause()
			if autoErr != nil {
				err = autoErr
			}
			fail(err)
			continue
		}
		if model == nil || revision != s.Revision {
			model, err = arches.NewOnline(a.bundle, arches.Options{Policy: arches.PolicyFixed, FixedBatch: o.groupBatch, SLOMS: float64(slo) / float64(time.Millisecond), DrainSeconds: drainWindow(slo)})
			if err != nil {
				fail(err)
				return
			}
			revision = s.Revision
			samples = nil
			if saved != nil && saved.Revision == revision && model.Restore(saved.Model) == nil {
				log.Printf("%s restored capacity checkpoint", name)
			} else {
				saved = nil
			}
		}
		if !s.Stable {
			tracker.pause()
			samples = nil
			status := map[string]any{"phase": "Waiting", "readyReplicas": s.Ready, "nextWorker": skipNextWorker("scaling or rollout in progress")}
			if auto != nil {
				if err := auto.undo(ctx, s.Ready, s.Desired); err != nil {
					autoErr = err
				}
			}
			if autoErr != nil {
				status["message"] = autoErr.Error()
			}
			publish(status)
			continue
		}
		if route != nil && route.rabbit != nil {
			s.forwarded = route.forwarded.Load()
			s.ackIncludesForwarded = true
		}
		if !s.ackIncludesForwarded {
			tracker.observe(s)
		}
		samples = append(samples, s)
		if len(samples) < 6 {
			continue
		}
		m, ok := windowMetrics(samples)
		seconds := s.at.Sub(samples[0].at).Seconds()
		arrived, forwarded := float64(s.added-samples[0].added)/seconds, float64(s.forwarded-samples[0].forwarded)/seconds
		samples = []reading{s}
		if !ok {
			publish(map[string]any{"phase": "Waiting", "message": "unstable measurement window"})
			continue
		}
		estRate, estOK := tracker.rate()
		if !s.ackIncludesForwarded {
			m.CapacityMsgS = &estRate
		}
		status := map[string]any{"phase": "Learning", "readyReplicas": s.Ready, "batchSize": s.batch, "incomingMsgPerSec": m.IncomingMsgS, "completedMsgPerSec": m.CompletedMsgS, "saturated": m.Saturated, "backlog": s.backlog}
		if o.forwards && (a.hub != nil || spec.Forward.Address != "") {
			status["forwardedMsgPerSec"] = forwarded
		}
		if clustered && a.hub != nil {
			// ARCHES and the plan decide for the load that the hub wants to send here, not only for the part
			// that the workers can already take.
			m.IncomingMsgS = max(m.IncomingMsgS, a.hub.load(spec.app(obj), spec.foreign()))
		}
		archesReplicas := 0 // 0: outside the policy range
		if s.Ready <= a.bundle.MaxPods && spec.MinReplicas <= a.bundle.MaxPods {
			d, err := model.Decide(m)
			if err != nil {
				fail(err)
				continue
			}
			status["recommendedBatch"] = d.BatchSize
			archesReplicas = min(spec.MaxReplicas, max(spec.MinReplicas, d.Pods))
			status["archesReplicas"] = archesReplicas
			// archesReplicas is the larger of these two, within the Consumer's limits.
			status["expertReplicas"], status["floorReplicas"] = d.ProposedPods, d.FloorPods
			saved = &savedCapacity{revision, model.Checkpoint()}
		} else {
			status["message"] = "Profiling beyond the policy range. No replica recommendation."
			if estOK {
				status["capacityMsgPerSec"] = estRate
				status["phase"] = "Observing"
			}
		}
		status["placement"] = s.Nodes
		measured := estRate
		behind := m.Saturated && model.Waiting(m)
		if behind && !estOK {
			// Workers are behind before enough completion intervals exist: fall back
			// to the current 5 s rate so a throttled node is not treated as unknown.
			measured = m.CompletedMsgS
		}
		required := model.RequiredRate(m)
		peak := demand.add(time.Now(), required)
		var next nextWorker
		latest, getErr := a.consumers.Get(ctx, name, meta.GetOptions{})
		unchanged := getErr == nil && latest.GetUID() == obj.GetUID() && latest.GetGeneration() == obj.GetGeneration()
		if unchanged && !spec.Queue.redis() {
			lookForRoom(s)
			if spec.Queue.DedicatedPod != "" {
				rabbitProfileStatus(status, latest, time.Now())
			}
			next = skipNextWorker("RabbitMQ uses ARCHES without Redis placement profiling")
		} else if unchanged {
			applyProfile(status, latest, s)
		} else {
			status["profileState"] = "WaitingForSamples"
			next = skipNextWorker("Consumer changed or could not be read")
		}
		if next.State == "" {
			lookForRoom(s)
		}
		isGPU := spec.ExclusiveGPU || (fitErr == nil && fit.NeedsGPU)
		switch {
		case next.State != "":
		case fitErr != nil:
			next = skipNextWorker("cannot check where a pod fits: %v", fitErr)
		case !isGPU && s.redisID == "":
			next = skipNextWorker("needs queue.dedicatedDeployment to know the Redis CPU budget")
		case behind && measured <= 0:
			next = skipNextWorker("messages wait but none complete")
		case s.Ready > a.bundle.MaxPods:
			next = skipNextWorker("beyond the policy range of %d replicas", a.bundle.MaxPods)
		default:
			reports := reportsFor(latest, s, time.Now())
			workerFit := fit
			workerFit.NeedsGPU = isGPU
			h, _ := status["profileHistory"].(*profileHistory)
			if h != nil && measured == 0 {
				measured = h.exceeded(s.Nodes, m.CompletedMsgS)
			}
			if measured > 0 {
				if h == nil {
					h = &profileHistory{Scope: scopeFor(latest, s)}
					status["profileHistory"] = h
				}
				h.remember(s.Nodes, measured)
				if isGPU && estOK {
					nodes := strings.Split(s.Nodes, ",")
					models := make([]string, len(nodes))
					for i, host := range nodes {
						models[i] = nodeGPUModel(host, workerFit, reports)
					}
					fleet := capacity.GPUFleet{Rates: h.GPURates, Direct: h.GPUDirect}
					if fleet.Observe(models, measured) {
						h.GPURates, h.GPUDirect = fleet.Rates, fleet.Direct
					}
				}
			}
			next = planNextWorker(strings.Split(s.Nodes, ","), s, h, reports, workerFit, measured, required,
				planLimits{min: spec.MinReplicas, max: min(spec.MaxReplicas, a.bundle.MaxPods), settled: peak, waiting: model.Waiting(m)})
		}
		status["nextWorker"] = next
		if clustered && a.hub != nil {
			lookForRoom(s)
			brokerKind := "redis"
			if !spec.Queue.redis() {
				brokerKind = "rabbitmq"
			}
			app := &hubpb.App{App: spec.app(obj), Remote: spec.foreign(), SloMs: float64(slo) / float64(time.Millisecond),
				Incoming: arrived, Completed: m.CompletedMsgS, Backlog: s.backlog, Capacity: measured,
				Arrived: s.added, ArrivedMs: s.at.UnixMilli(), Workers: int32(s.Ready), Batch: int32(s.batch), Share: fit.Share,
				Broker: brokerKind, Placement: s.Nodes}
			if next.Current != nil {
				app.Capacity = *next.Current
			} else if v, ok := model.EstimatedCapacity(s.batch, s.Ready); measured == 0 && ok {
				app.Capacity = v
			} else if app.Capacity == 0 && s.ackIncludesForwarded && m.Saturated && m.CompletedMsgS > 0 {
				app.Capacity = m.CompletedMsgS
			}
			if auto != nil && !time.Now().Before(auto.noAddsUntil) {
				for _, h := range fit.Hosts {
					app.Fits += int32(h.Room)
				}
				app.MayAdd = int32(max(0, min(spec.MaxReplicas, a.bundle.MaxPods)-s.Ready))
			}
			a.hub.measured(name, app)
		}
		if archesReplicas > 0 {
			n, source := recommend(archesReplicas, next.Plan, spec.MinReplicas, spec.MaxReplicas)
			status["recommendedReplicas"], status["recommendationSource"] = n, source
			if auto != nil && unchanged {
				inFlight := max(int64(0), s.backlog-s.lag)
				var busy map[string]int64
				if n < s.Desired && inFlight > 0 {
					if m, err := b.busyConsumers(ctx); err == nil {
						busy = m
					}
				}
				scaled, err := auto.apply(ctx, s.Desired, n, source, next.Plan, fit, inFlight, busy)
				if err != nil {
					status["message"] = err.Error()
				}
				if scaled {
					samples = nil
					tracker.pause()
				}
			}
		}
		if data, readErr := os.ReadFile("/profiles/" + name + ".json"); readErr == nil {
			var profile capacity.PlacementProfile
			if err := json.Unmarshal(data, &profile); err != nil {
				log.Printf("%s invalid profile: %v", name, err)
			} else if !spec.ExclusiveGPU && status["profileState"] != "Ready" && status["profileState"] != "Fitted" && s.Ready <= a.bundle.MaxPods && profile.Revision == s.Revision && profile.RedisNode != "" && profile.RedisNode == s.redisNode && profile.Batch == s.batch && profile.Quota == s.quota {
				if rate, err := profile.Rate(strings.Split(s.Nodes, ",")); err == nil {
					status["forecastMsgPerSec"] = rate
					delete(status, "profileMessage")
					status["profileSource"] = "ConfigMap"
					status["profileState"] = "Imported"
					status["profile"] = profile
				} else {
					log.Printf("%s forecast unavailable: %v", name, err)
				}
			}
		} else if !os.IsNotExist(readErr) {
			log.Printf("%s profile: %v", name, readErr)
		}
		if v, ok := model.EstimatedCapacity(s.batch, s.Ready); ok && spec.MinReplicas <= a.bundle.MaxPods {
			status["capacityMsgPerSec"] = v
			status["phase"] = "Observing"
		}

		publish(status)
	}
}

// rateTracker feeds 1 s readings into a completion-interval estimator,
// resetting whenever placement, Redis identity, or batch size changes.
type rateTracker struct {
	est             *capacity.RateEstimator
	identity, redis string
	batch           int
	prev            reading
	hasPrev         bool
}

func newRateTracker(margin float64) *rateTracker {
	return &rateTracker{est: capacity.NewRateEstimator(margin)}
}

func (t *rateTracker) pause() {
	t.est.Pause()
	t.hasPrev = false
}

func (t *rateTracker) observe(s reading) {
	if s.Identity != t.identity || s.redisID != t.redis || s.batch != t.batch {
		t.est.Reset()
		t.identity, t.redis, t.batch = s.Identity, s.redisID, s.batch
		t.hasPrev = false
	}
	if !t.hasPrev || s.at.Sub(t.prev.at) > 2*time.Second {
		t.est.Pause()
		t.prev, t.hasPrev = s, true
		return
	}
	t.est.Observe(s.at, s.acked, s.busy(t.prev))
	t.prev = s
}

func (t *rateTracker) rate() (float64, bool) {
	return t.est.Rate()
}
