package cli

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kemalcanbora/constellation/internal/hub"
	hubpb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
	"github.com/kemalcanbora/constellation/internal/kube"
	"github.com/kemalcanbora/constellation/internal/measure"
	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
)

func newHubCommand() *cobra.Command {
	var listen string
	var round time.Duration
	var forecaster, history, statusAt string
	cmd := &cobra.Command{Use: "hub", Short: "Decide how much of each application's work goes to which cluster", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if round < time.Second {
				return fmt.Errorf("--round must be at least 1s")
			}
			listener, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			ctx, cancel := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer cancel()
			w, err := newWire()
			if err != nil {
				return err
			}
			server, h := grpc.NewServer(append(w.server(), allowPings, grpc.UnaryInterceptor(ownReports))...), hub.NewServer(round)
			hubpb.RegisterHubServer(server, h)
			if history != "" {
				if err := h.LoadHistory(history); err != nil {
					return err
				}
			}
			if forecaster != "" {
				go h.Forecast(ctx, forecaster)
			}
			if statusAt != "" {
				port, err := net.Listen("tcp", statusAt)
				if err != nil {
					return err
				}
				go func() { log.Printf("status: %v", http.Serve(port, h)) }()
			}
			go func() {
				<-ctx.Done()
				server.GracefulStop()
			}()
			log.Printf("hub on %s, round %s", listen, round)
			return server.Serve(listener)
		}}
	cmd.Flags().StringVar(&listen, "listen", ":7444", "address for the agents")
	cmd.Flags().DurationVar(&round, "round", 10*time.Second, "time between two decisions")
	cmd.Flags().StringVar(&forecaster, "forecaster", "", "URL of the forecast service (default: no forecasts)")
	cmd.Flags().StringVar(&statusAt, "status", ":7445", "address where constellation clusters and apps ask, without encryption; empty for none")
	cmd.Flags().StringVar(&history, "history", "", "JSON file with the load per minute before the start (see LoadHistory)")
	return cmd
}

const (
	// firstRound is the time between two reports until the hub tells its round length.
	firstRound = 5 * time.Second
	// hubConnected is what join waits for in the agent's log.
	hubConnected = "hub: connected"
	// keepOrders is how long the routers go on without the hub. Then every cluster works alone.
	keepOrders = time.Minute
	// defaultStaleAfter is the age at which a measurement is no longer reported when startLimit is default.
	// Nothing is measured while the workers of an application change.
	defaultStaleAfter = defaultStartLimit + 30*time.Second
)

// hubLink reports to the hub and applies its orders.
type hubLink struct {
	client           hubpb.HubClient
	cluster, address string
	peers            *peers
	installer        *installer // nil: applications of other clusters are not installed here
	staleAfter       time.Duration

	mu      sync.Mutex
	apps    map[string]measuredApp // by Consumer
	routers map[string]*router     // by Consumer
	loads   []*hubpb.Load
	latency map[string]float64         // round trip to other clusters in ms
	offered map[string]*hubpb.Template // own applications that may run elsewhere, by Consumer
	space   hubpb.Report               // only the fields about nodes
}

type measuredApp struct {
	*hubpb.App
	at time.Time
}

func newHubLink(hubAddress, cluster, address string, p *peers) (*hubLink, error) {
	conn, err := p.wire.dial(hubAddress, hubRole)
	if err != nil {
		return nil, err
	}
	return &hubLink{client: hubpb.NewHubClient(conn), cluster: cluster, address: address, peers: p,
		apps: map[string]measuredApp{}, routers: map[string]*router{}, offered: map[string]*hubpb.Template{}}, nil
}

func (l *hubLink) setAddress(address string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.address = address
	log.Printf("other clusters reach this agent at %s", address)
}

func (l *hubLink) measured(consumer string, app *hubpb.App) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.apps[consumer] = measuredApp{app, time.Now()}
}

func (l *hubLink) staleLimit() time.Duration {
	if l.staleAfter > 0 {
		return l.staleAfter
	}
	return defaultStaleAfter
}

// notRunning reports an application without measured workers, unless there is a measurement.
func (l *hubLink) notRunning(consumer string, app *hubpb.App) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if old, ok := l.apps[consumer]; !ok || old.Workers == 0 || time.Since(old.at) > l.staleLimit() {
		l.apps[consumer] = measuredApp{app, time.Now()}
	}
}

func (l *hubLink) forgetApp(consumer string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.apps, consumer)
}

// offer tells the other clusters what they need to run an application; nil withdraws it.
func (l *hubLink) offer(consumer string, t *hubpb.Template) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if t == nil {
		delete(l.offered, consumer)
	} else {
		l.offered[consumer] = t
	}
}

// prepare reports whether the hub wants one worker ready because work may come soon.
func (l *hubLink) prepare(app string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.loads, func(v *hubpb.Load) bool { return v.App == app && v.Remote && v.Prepare })
}

// load is the rate that the hub asks the workers of an application to be ready for, 0 without one.
func (l *hubLink) load(app string, remote bool) float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	rate := 0.
	for _, v := range l.loads {
		if v.App == app && v.Remote == remote {
			rate += v.Rate
		}
	}
	return rate
}

// route sets the router of a Consumer that has work of its own.
func (l *hubLink) route(consumer string, r *router) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.routers[consumer] = r
}

func (l *hubLink) forget(consumer string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.routers, consumer)
	delete(l.offered, consumer)
	delete(l.apps, consumer)
}

func (l *hubLink) run(ctx context.Context) {
	round, last, problem := firstRound, time.Now(), "not connected yet"
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		orders, err := l.client.Exchange(call, l.report())
		cancel()
		if err == nil {
			if problem != "" {
				log.Print(hubConnected)
			}
			last, problem = time.Now(), ""
			round = max(time.Second, time.Duration(orders.RoundSeconds*float64(time.Second)))
			l.apply(orders)
			l.ping(ctx, orders.Peers)
			if l.installer != nil {
				l.installer.round(ctx, orders.Templates)
			}
		} else if ctx.Err() == nil {
			if text := err.Error(); text != problem {
				problem = text
				log.Printf("hub: %v", err)
			}
			if time.Since(last) > keepOrders {
				l.apply(&hubpb.Orders{})
				if l.installer != nil {
					l.installer.round(ctx, nil) // their work is done some time, then they stop
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(round):
		}
	}
}

// lookAtNodes keeps cluster space and real kernel node load up to date for the hub and UI.
func (l *hubLink) lookAtNodes(ctx context.Context, c *kube.Client, ns string) {
	problem := ""
	for ; ctx.Err() == nil; sleepFor(ctx, 5*time.Second) {
		call, cancel := context.WithTimeout(ctx, 4*time.Second)
		snap, err := c.Snapshot(call)
		loads := scrapeNodeLoads(call, c, ns)
		cancel()
		if err != nil {
			if text := err.Error(); text != problem {
				problem = text
				log.Printf("free space for the hub: %v", err)
			}
			continue
		}
		var all, free measure.Resources
		var gpuAll, gpuFree int32
		count := int32(0)
		nodes := make([]*hubpb.NodeInfo, 0, len(snap.Nodes))
		for _, n := range snap.Nodes {
			nf := n.Free()
			cpuLoad, memLoad, gpuLoad := -1.0, -1.0, -1.0
			gpuModel := n.GPUModel
			if nl, ok := loads[n.Name]; ok {
				cpuLoad, memLoad, gpuLoad = nl.CPULoadPct, nl.MemLoadPct, nl.GPULoadPct
				if gpuModel == "" && nl.GPUModel != "" {
					gpuModel = nl.GPUModel
				}
			}
			nodes = append(nodes, &hubpb.NodeInfo{
				Name:          n.Name,
				Arch:          n.Arch,
				Ready:         n.Ready,
				Schedulable:   n.Schedulable,
				Cpu:           float64(n.Allocatable.MilliCPU) / 1000,
				CpuFree:       float64(nf.MilliCPU) / 1000,
				Memory:        float64(n.Allocatable.Memory),
				MemoryFree:    float64(nf.Memory),
				Gpu:           int32(n.Allocatable.GPU),
				GpuFree:       int32(nf.GPU),
				GpuModel:      gpuModel,
				Pods:          int32(n.Pods),
				MaxPods:       int32(n.MaxPods),
				CpuLoadPct:    cpuLoad,
				MemoryLoadPct: memLoad,
				GpuLoadPct:    gpuLoad,
			})
			if n.Ready {
				// Production GPU nodes are usually tainted so only GPU pods land on them;
				// still count their GPUs in cluster GPU capacity/usage.
				gpuAll += int32(n.Allocatable.GPU)
				gpuFree += int32(nf.GPU)
			}
			if n.Ready && n.Schedulable {
				all, free, count = all.Add(n.Allocatable), free.Add(nf), count+1
			}
		}
		l.mu.Lock()
		l.space.Nodes, l.space.Cpu, l.space.CpuFree = count, float64(all.MilliCPU)/1000, float64(free.MilliCPU)/1000
		l.space.Memory, l.space.MemoryFree = float64(all.Memory), float64(free.Memory)
		l.space.Gpu, l.space.GpuFree = gpuAll, gpuFree
		l.space.NodeList = nodes
		l.mu.Unlock()
	}
}

func sleepFor(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func (l *hubLink) report() *hubpb.Report {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := &hubpb.Report{Cluster: l.cluster, Address: l.address, LatencyMs: l.latency,
		Nodes: l.space.Nodes, Cpu: l.space.Cpu, CpuFree: l.space.CpuFree, Memory: l.space.Memory, MemoryFree: l.space.MemoryFree,
		Gpu: l.space.Gpu, GpuFree: l.space.GpuFree, NodeList: l.space.NodeList}
	for name, a := range l.apps {
		if time.Since(a.at) > l.staleLimit() {
			delete(l.apps, name)
			continue
		}
		r.Apps = append(r.Apps, a.App)
	}
	for _, t := range l.offered {
		r.Templates = append(r.Templates, t)
	}
	return r
}

func (l *hubLink) apply(orders *hubpb.Orders) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.loads = orders.Loads
	rates := map[string]map[string]float64{}
	for _, f := range orders.Flows {
		if rates[f.App] == nil {
			rates[f.App] = map[string]float64{}
		}
		rates[f.App][f.Address] += f.Rate
	}
	for _, r := range l.routers {
		r.set(rates[r.app])
	}
}

// ping measures the way that the messages take: a call to the other agent. Any answer of the agent
// counts, also that it does not know the empty application.
func (l *hubLink) ping(ctx context.Context, others []*hubpb.Peer) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	latency := map[string]float64{}
	for _, p := range others {
		client, err := l.peers.client(p.Address)
		if err != nil {
			log.Printf("cluster %s: %v", p.Cluster, err)
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			start := time.Now()
			if _, err := client.Deliver(ctx, &pb.Batch{}); err != nil && status.Code(err) != codes.NotFound {
				return
			}
			mu.Lock()
			latency[p.Cluster] = float64(time.Since(start)) / float64(time.Millisecond)
			mu.Unlock()
		}()
	}
	wg.Wait()
	l.mu.Lock()
	l.latency = latency
	l.mu.Unlock()
}
