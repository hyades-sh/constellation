package hub

import (
	"cmp"
	"encoding/json"
	"net/http"
	"slices"
	"time"
)

// Status is what the hub knows and what it decided last, for people.
type Status struct {
	Round    float64         `json:"roundSeconds"`
	Clusters []ClusterStatus `json:"clusters"`
	Apps     []AppStatus     `json:"apps"`
}

type ClusterStatus struct {
	Name      string             `json:"name"`
	Seconds   float64            `json:"secondsSinceReport"`
	Silent    bool               `json:"silent"` // gets no more work
	TakesWork bool               `json:"takesWork"`
	Nodes     int                `json:"nodes"`  // that take pods; 0 if the agent may not look
	CPU       [2]float64         `json:"cpu"`    // free, all, in cores
	Memory    [2]float64         `json:"memory"` // free, all, in bytes
	RoundTrip map[string]float64 `json:"roundTripMs"`
}

type AppStatus struct {
	App      string        `json:"app"`
	Home     string        `json:"home"`
	Incoming float64       `json:"incoming"` // messages/s
	Unplaced float64       `json:"unplaced"` // messages/s that no cluster can take
	Expected float64       `json:"expected"` // forecast peak in messages/s, 0 without one
	Places   []PlaceStatus `json:"places"`   // home first
}

// PlaceStatus is one application in one cluster.
type PlaceStatus struct {
	Cluster  string  `json:"cluster"`
	Workers  int     `json:"workers"`
	Done     float64 `json:"done"`     // messages/s
	Capacity float64 `json:"capacity"` // messages/s of these workers, 0 if not measured
	Waiting  int64   `json:"waiting"`
	Sent     float64 `json:"sent"`  // messages/s that the hub sends here from the home cluster
	Ready    bool    `json:"ready"` // kept ready because of a forecast
	Problem  string  `json:"problem,omitempty"`
}

// Status describes the last round. Clusters that share a Consumer name have one entry for each home.
func (s *Server) Status(now time.Time) Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := Status{Round: s.Round.Seconds(), Clusters: []ClusterStatus{}, Apps: []AppStatus{}}
	places := map[string][]PlaceStatus{} // in other clusters, by application
	for name, v := range s.reports {
		r, age := v.report, now.Sub(v.at)
		out.Clusters = append(out.Clusters, ClusterStatus{Name: name, Seconds: age.Seconds(), Silent: age > 3*s.Round, TakesWork: r.Address != "",
			Nodes: int(r.Nodes), CPU: [2]float64{r.CpuFree, r.Cpu}, Memory: [2]float64{r.MemoryFree, r.Memory}, RoundTrip: r.LatencyMs})
		for _, a := range r.Apps {
			p := PlaceStatus{Cluster: name, Workers: int(a.Workers), Done: a.Completed, Capacity: a.Capacity, Waiting: a.Backlog, Problem: a.Problem}
			if a.Remote {
				places[a.App] = append(places[a.App], p)
			} else {
				out.Apps = append(out.Apps, AppStatus{App: a.App, Home: name, Incoming: a.Incoming, Places: []PlaceStatus{p}})
			}
		}
	}
	for i := range out.Apps {
		a := &out.Apps[i]
		a.Unplaced = s.flows[lane{a.App, a.Home, ""}]
		if h := s.history[source{a.App, a.Home}]; h != nil {
			a.Expected = h.expected()
		}
		away := places[a.App]
		slices.SortFunc(away, func(x, y PlaceStatus) int { return cmp.Compare(x.Cluster, y.Cluster) })
		for _, p := range away {
			l := lane{a.App, a.Home, p.Cluster}
			p.Sent, p.Ready = s.flows[l], s.ready[l]
			a.Places = append(a.Places, p)
		}
	}
	slices.SortFunc(out.Clusters, func(x, y ClusterStatus) int { return cmp.Compare(x.Name, y.Name) })
	slices.SortFunc(out.Apps, func(x, y AppStatus) int { return cmp.Or(cmp.Compare(x.App, y.App), cmp.Compare(x.Home, y.Home)) })
	return out
}

// ServeHTTP answers with the status as JSON. It cannot change anything.
func (s *Server) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.Status(time.Now()))
}
