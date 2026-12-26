// Package hub decides how much of each application's work goes to which cluster. Agents report what they
// measure and get their part of the answer back.
package hub

import (
	"cmp"
	"math"
	"slices"

	pb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
)

const (
	// Margin of the capacity stays free, as in ARCHES.
	Margin = 0.1
	// drainSeconds is how fast a backlog should be gone, as in ARCHES.
	drainSeconds = 60
	// growth is how much more than its workers can do goes to a target that can still add some, or whose
	// workers were never measured. At their limit they get measured, and the target sees that it needs
	// more. The routers stop when work piles up there (transfer.Sender.MaxWait).
	growth = 1.25
	// idleQueue is the waiting work in seconds below which workers count as keeping up.
	idleQueue = 0.1
	// changePenalty is added to the cost of a target that gets no work of this application yet. A cost of
	// 1 is a whole cluster.
	changePenalty = 0.01
	// negligible is a rate that rounding leaves over, messages/s.
	negligible = 1e-6
)

// Flow is work of one application. An application of which nothing leaves has none.
type Flow struct {
	App, From string
	To        string  // "" if no cluster can take it, From for what stays at home
	Wanted    float64 // messages/s that To should take once it has enough workers
	Rate      float64 // messages/s that it can take now; 0 until the application runs there
	Prepare   bool    // only expected: To should have one worker ready
}

type lane struct{ app, from, to string }

// site is one application in one cluster.
type site struct {
	*pb.App
	cluster *pb.Report
	each    float64 // messages/s of one worker, 0 if unknown
	workers float64 // with those that this decision plans to add
	given   float64 // messages/s that this decision wants to send here
	now     float64 // messages/s that the workers can still take now
}

func (s *site) drain() float64 {
	return max(drainSeconds, (1-Margin)*s.SloMs/1000)
}

func (s *site) load() float64 { return (1+Margin)*s.Incoming + float64(s.Backlog)/s.drain() }

// decide keeps the work at home that the home cluster can do, now or with more workers. The rest goes to
// other clusters: applications with the shortest SLO first, cheapest cluster first. used holds the lanes
// of the last decision, expected the forecast load in messages/s. No work leaves because of a forecast, it
// only lets a cluster get ready.
func decide(reports []*pb.Report, used map[lane]bool, expected map[source]float64) []Flow {
	var homes []*site
	targets, slowest := map[string][]*site{}, map[string]float64{}
	for _, r := range reports {
		for _, a := range r.Apps {
			s := &site{App: a, cluster: r, workers: float64(a.Workers)}
			if a.Capacity > 0 && a.Workers > 0 {
				// Workers that complete more than was measured can do at least that.
				s.each = max(a.Capacity, a.Completed) / s.workers
				if v := slowest[a.App]; v == 0 || s.each < v {
					slowest[a.App] = s.each
				}
			}
			if a.Remote {
				targets[a.App] = append(targets[a.App], s)
			} else {
				homes = append(homes, s)
			}
		}
	}
	slices.SortFunc(homes, func(a, b *site) int {
		return cmp.Or(cmp.Compare(a.SloMs, b.SloMs), cmp.Compare(a.App.App, b.App.App), cmp.Compare(a.cluster.Cluster, b.cluster.Cluster))
	})

	// The applications of a cluster share its free space. taken is the part that is spoken for.
	taken := map[string]float64{}
	room := func(s *site) float64 {
		free := math.Floor(float64(s.Fits)*(1-taken[s.cluster.Cluster]) + 1e-9)
		return max(0, min(free, float64(s.Workers+s.MayAdd)-s.workers))
	}
	// more is how many workers are missing for a load that includes the margin.
	more := func(s *site, load float64) float64 { return max(0, math.Ceil(load/s.each-1e-9)-s.workers) }
	add := func(s *site, n float64) {
		if n > 0 {
			s.workers += n
			taken[s.cluster.Cluster] += n / float64(s.Fits)
		}
	}

	// Every cluster serves its own queues first.
	leaving := map[*site]float64{}
	for _, h := range homes {
		if h.each == 0 {
			continue // not measured: its workers have kept up so far
		}
		add(h, min(room(h), more(h, h.load())))
		if over := (h.load() - h.each*h.workers) / (1 + Margin); over > 0 {
			leaving[h] = over
		}
	}

	for app, sites := range targets {
		for _, t := range sites {
			if t.each > 0 && room(t) < 1 {
				if float64(t.Backlog) < idleQueue*t.Completed {
					// They keep up with all they get. After a slow moment the measured capacity stays low
					// for good, unless they get enough work to show more.
					t.each = max(t.each, (1+Margin)*growth*t.Completed/t.workers)
				}
				t.now = max(0, t.each*t.workers-float64(t.Backlog)/t.drain()) / (1 + Margin)
				continue
			}
			t.each = cmp.Or(t.each, slowest[app])
			t.now = growth * max(t.each*t.workers, t.Completed)
		}
	}
	// cheapest finds where up to this rate of h's work costs least, and how much of it fits there.
	cheapest := func(h *site, over float64) (best *site, bestRate float64) {
		from, bestCost := h.cluster, 0.
		for _, t := range targets[h.App.App] {
			latency, reached := from.LatencyMs[t.cluster.Cluster]
			if !reached || t.cluster.Address == "" || t.cluster == from {
				continue
			}
			// A message can wait for the whole batch that it is read with.
			if latency+1000*float64(t.Batch)/t.each > (1-Margin)*h.SloMs {
				continue
			}
			rate := min(over, t.each*(t.workers+room(t))/(1+Margin)-t.given)
			if rate <= negligible {
				continue
			}
			cost := more(t, (t.given+rate)*(1+Margin)) * t.Share
			if !used[lane{h.App.App, from.Cluster, t.cluster.Cluster}] {
				cost += changePenalty
			}
			cost /= rate
			if best == nil || cost < bestCost || cost == bestCost && latency < from.LatencyMs[best.cluster.Cluster] {
				best, bestCost, bestRate = t, cost, rate
			}
		}
		return best, bestRate
	}

	var flows []Flow
	for _, h := range homes {
		app, from := h.App.App, h.cluster.Cluster
		if leaving[h] > negligible {
			stays := h.each * h.workers / (1 + Margin)
			flows = append(flows, Flow{App: app, From: from, To: from, Wanted: stays, Rate: stays})
		}
		for over := leaving[h]; over > negligible; {
			best, rate := cheapest(h, over)
			if best == nil {
				flows = append(flows, Flow{App: app, From: from, Wanted: over})
				break
			}
			best.given += rate
			add(best, more(best, best.given*(1+Margin)))
			now := min(rate, best.now)
			best.now -= now
			over -= rate
			flows = append(flows, Flow{App: app, From: from, To: best.cluster.Cluster, Wanted: rate, Rate: now})
		}
	}
	for _, h := range homes {
		load := expected[source{h.App.App, h.cluster.Cluster}]
		if h.each == 0 || leaving[h] > negligible {
			continue
		}
		if over := load - h.each*(h.workers+room(h))/(1+Margin); over > negligible {
			if best, _ := cheapest(h, over); best != nil {
				flows = append(flows, Flow{App: h.App.App, From: h.cluster.Cluster, To: best.cluster.Cluster, Wanted: over, Prepare: true})
			}
		}
	}
	return flows
}
