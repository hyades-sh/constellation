package hub

import (
	"cmp"
	"context"
	"log"
	"math"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
)

// Server is the hub. It keeps only the last report of each cluster, so it can restart at any time.
type Server struct {
	pb.UnimplementedHubServer
	Round time.Duration

	mu       sync.Mutex
	started  time.Time
	reports  map[string]received
	flows    map[lane]float64 // of the last decision
	ready    map[lane]bool    // clusters that only get ready, of the last decision
	history  map[source]*history
	told     map[string]string // problems that were logged, by cluster and application
	timeline []TimelinePoint   // recent snapshots for the web UI, capped in memory
	lastSnap time.Time
}

type received struct {
	report *pb.Report
	at     time.Time
}

func NewServer(round time.Duration) *Server {
	return &Server{Round: round, started: time.Now(), reports: map[string]received{}, flows: map[lane]float64{}, told: map[string]string{}, history: map[source]*history{}}
}

// Exchange stores the report, decides again and returns what concerns this cluster.
func (s *Server) Exchange(_ context.Context, r *pb.Report) (*pb.Orders, error) {
	if r.Cluster == "" {
		return nil, status.Error(codes.InvalidArgument, "report without a cluster name")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if old, ok := s.reports[r.Cluster]; !ok {
		log.Printf("cluster %s joined, reachable at %q", r.Cluster, r.Address)
	} else if old.report.Address != r.Address {
		log.Printf("cluster %s moved from %q to %q: is the name used twice?", r.Cluster, old.report.Address, r.Address)
	}
	s.reports[r.Cluster] = received{r, now}
	for _, a := range r.Apps {
		if src := (source{a.App, r.Cluster}); !a.Remote && a.ArrivedMs > 0 {
			if s.history[src] == nil {
				s.history[src] = &history{}
			}
			s.history[src].add(a.ArrivedMs, a.Arrived)
		}
	}
	if now.Sub(s.started) < 2*s.Round {
		// An order from the first reports alone would stop routes to clusters that report next.
		return nil, status.Error(codes.Unavailable, "the hub just started and collects reports")
	}
	var reports []*pb.Report
	for name, v := range s.reports {
		if now.Sub(v.at) > 3*s.Round {
			log.Printf("cluster %s is silent, it gets no more work", name)
			delete(s.reports, name)
			continue
		}
		reports = append(reports, v.report)
	}
	slices.SortFunc(reports, func(a, b *pb.Report) int { return cmp.Compare(a.Cluster, b.Cluster) })
	flows := s.decide(reports)
	s.recordTimeline(now)
	for _, t := range r.Templates {
		s.tell(r.Cluster, t.App, t.Problem)
	}
	for _, a := range r.Apps {
		if a.Remote {
			s.tell(r.Cluster, a.App, a.Problem)
		}
	}

	orders := &pb.Orders{RoundSeconds: s.Round.Seconds()}
	for _, p := range reports {
		if p != r && p.Address != "" {
			orders.Peers = append(orders.Peers, &pb.Peer{Cluster: p.Cluster, Address: p.Address})
		}
	}
	offered := map[string]bool{}
	for _, p := range reports {
		for _, t := range p.Templates {
			if p != r && t.Problem == "" && !offered[t.App] {
				offered[t.App] = true
				orders.Templates = append(orders.Templates, t)
			}
		}
	}
	for _, f := range flows {
		if f.To == r.Cluster {
			load := &pb.Load{App: f.App, Remote: f.From != f.To, Prepare: f.Prepare}
			if !f.Prepare {
				load.Rate = f.Wanted
			}
			orders.Loads = append(orders.Loads, load)
		} else if f.From == r.Cluster && f.Rate > 0 {
			orders.Flows = append(orders.Flows, &pb.Flow{App: f.App, Address: s.reports[f.To].report.Address, Rate: f.Rate})
		}
	}
	return orders, nil
}

// tell logs a problem once.
func (s *Server) tell(cluster, app, problem string) {
	key := cluster + " " + app
	if problem != "" && s.told[key] != problem {
		log.Printf("%s: %s: %s", app, cluster, problem)
	}
	s.told[key] = problem
}

// decide remembers the lanes for the next decision and logs what changed noticeably.
func (s *Server) decide(reports []*pb.Report) []Flow {
	used := map[lane]bool{}
	for l := range s.flows {
		used[l] = l.to != ""
	}
	expected := map[source]float64{}
	for src, h := range s.history {
		expected[src] = h.expected()
	}
	flows := decide(reports, used, expected)
	next, ready := map[lane]float64{}, map[lane]bool{}
	for _, f := range flows {
		if f.To == f.From {
			continue
		}
		l := lane{f.App, f.From, f.To}
		if f.Prepare {
			if ready[l] = true; !s.ready[l] {
				log.Printf("%s: %s expects up to %.1f msg/s in the next %d minutes, %s gets ready", f.App, f.From, expected[source{f.App, f.From}], horizon, f.To)
			}
			continue
		}
		if f.To == "" {
			next[l] = f.Wanted
		} else {
			next[l] = f.Rate
		}
		if old, ok := s.flows[l]; ok && (next[l] == old || math.Abs(next[l]-old) < 0.1*old) {
			next[l] = old // small steps add up until they are logged
		} else if f.To == "" {
			log.Printf("%s: %s cannot do %.1f msg/s and no cluster can take them", f.App, f.From, f.Wanted)
		} else {
			log.Printf("%s: %s -> %s (%.0f ms) %.1f msg/s, wanted %.1f", f.App, f.From, f.To, s.reports[f.From].report.LatencyMs[f.To], f.Rate, f.Wanted)
		}
	}
	for l := range s.flows {
		if _, ok := next[l]; !ok && l.to != "" {
			log.Printf("%s: %s -> %s stopped", l.app, l.from, l.to)
		}
	}
	s.flows, s.ready = next, ready
	return flows
}
