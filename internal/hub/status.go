package hub

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"time"
)

//go:embed ui/index.html
var uiHTML []byte

const maxTimelinePoints = 120

// Status is what the hub knows and what it decided last, for people.
type Status struct {
	Round    float64         `json:"roundSeconds"`
	Clusters []ClusterStatus `json:"clusters"`
	Apps     []AppStatus     `json:"apps"`
	Timeline []TimelinePoint `json:"timeline,omitempty"`
}

type ClusterStatus struct {
	Name      string             `json:"name"`
	Seconds   float64            `json:"secondsSinceReport"`
	Silent    bool               `json:"silent"` // gets no more work
	TakesWork bool               `json:"takesWork"`
	Nodes     int                `json:"nodes"`  // that take pods; 0 if the agent may not look
	CPU       [2]float64         `json:"cpu"`    // free, all, in cores
	Memory    [2]float64         `json:"memory"` // free, all, in bytes
	GPU       [2]int             `json:"gpu"`    // free, all
	NodeList  []NodeStatus       `json:"nodeList,omitempty"`
	RoundTrip map[string]float64 `json:"roundTripMs"`
}

type NodeStatus struct {
	Name        string     `json:"name"`
	Arch        string     `json:"arch,omitempty"`
	Ready       bool       `json:"ready"`
	Schedulable bool       `json:"schedulable"`
	CPU         [2]float64 `json:"cpu"`    // free, all, in cores (Kubernetes requested/allocatable)
	Memory      [2]float64 `json:"memory"` // free, all, in bytes (Kubernetes requested/allocatable)
	GPU         [2]int     `json:"gpu"`    // free, all (Kubernetes allocated/allocatable)
	GPUModel    string     `json:"gpuModel,omitempty"`
	Pods        [2]int     `json:"pods"` // running, max
	CPULoadPct  *float64   `json:"cpuLoadPct,omitempty"`
	MemLoadPct  *float64   `json:"memLoadPct,omitempty"`
	GPULoadPct  *float64   `json:"gpuLoadPct,omitempty"`
}

func optPct(v float64) *float64 {
	if v < 0 {
		return nil
	}
	x := v
	return &x
}

type AppStatus struct {
	App      string        `json:"app"`
	Home     string        `json:"home"`
	Broker   string        `json:"broker,omitempty"`
	SloMs    float64       `json:"sloMs,omitempty"`
	Incoming float64       `json:"incoming"` // messages/s
	Unplaced float64       `json:"unplaced"` // messages/s that no cluster can take
	Expected float64       `json:"expected"` // forecast peak in messages/s, 0 without one
	Places   []PlaceStatus `json:"places"`   // home first
}

// PlaceStatus is one application in one cluster.
type PlaceStatus struct {
	Cluster  string   `json:"cluster"`
	Workers  int      `json:"workers"`
	Done     float64  `json:"done"`     // messages/s
	Capacity float64  `json:"capacity"` // messages/s of these workers, 0 if not measured
	Waiting  int64    `json:"waiting"`
	Sent     float64  `json:"sent"`  // messages/s that the hub sends here from the home cluster
	Ready    bool     `json:"ready"` // kept ready because of a forecast
	Fits     int      `json:"fits"`
	MayAdd   int      `json:"mayAdd"`
	Nodes    []string `json:"nodes,omitempty"`
	Problem  string   `json:"problem,omitempty"`
}

// TimelinePoint captures aggregate and per-app rates at one point in time for UI sparklines.
type TimelinePoint struct {
	At   int64                  `json:"at"` // Unix milliseconds
	Apps map[string]AppSnapshot `json:"apps"`
}

type AppSnapshot struct {
	Incoming float64 `json:"incoming"`
	Done     float64 `json:"done"`
	Sent     float64 `json:"sent"`
	Waiting  int64   `json:"waiting"`
}

func splitNodes(raw string) []string {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// recordTimeline appends one snapshot at most once per half-round (minimum 2 s). Caller holds s.mu.
func (s *Server) recordTimeline(now time.Time) {
	gap := max(2*time.Second, s.Round/2)
	if !s.lastSnap.IsZero() && now.Sub(s.lastSnap) < gap {
		return
	}
	s.lastSnap = now
	pt := TimelinePoint{At: now.UnixMilli(), Apps: map[string]AppSnapshot{}}
	for cluster, v := range s.reports {
		for _, a := range v.report.Apps {
			cur := pt.Apps[a.App]
			if !a.Remote {
				cur.Incoming += a.Incoming
				for l, rate := range s.flows {
					if l.app == a.App && l.from == cluster && l.to != "" && l.to != l.from {
						cur.Sent += rate
					}
				}
			}
			cur.Done += a.Completed
			cur.Waiting += a.Backlog
			pt.Apps[a.App] = cur
		}
	}
	s.timeline = append(s.timeline, pt)
	if len(s.timeline) > maxTimelinePoints {
		s.timeline = s.timeline[len(s.timeline)-maxTimelinePoints:]
	}
}

// Status describes the last round. Clusters that share a Consumer name have one entry for each home.
func (s *Server) Status(now time.Time) Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := Status{Round: s.Round.Seconds(), Clusters: []ClusterStatus{}, Apps: []AppStatus{}}
	places := map[string][]PlaceStatus{} // in other clusters, by application
	for name, v := range s.reports {
		r, age := v.report, now.Sub(v.at)
		var nodes []NodeStatus
		for _, n := range r.NodeList {
			nodes = append(nodes, NodeStatus{
				Name:        n.Name,
				Arch:        n.Arch,
				Ready:       n.Ready,
				Schedulable: n.Schedulable,
				CPU:         [2]float64{n.CpuFree, n.Cpu},
				Memory:      [2]float64{n.MemoryFree, n.Memory},
				GPU:         [2]int{int(n.GpuFree), int(n.Gpu)},
				GPUModel:    n.GpuModel,
				Pods:        [2]int{int(n.Pods), int(n.MaxPods)},
				CPULoadPct:  optPct(n.CpuLoadPct),
				MemLoadPct:  optPct(n.MemoryLoadPct),
				GPULoadPct:  optPct(n.GpuLoadPct),
			})
		}
		out.Clusters = append(out.Clusters, ClusterStatus{
			Name: name, Seconds: age.Seconds(), Silent: age > 3*s.Round, TakesWork: r.Address != "",
			Nodes: int(r.Nodes), CPU: [2]float64{r.CpuFree, r.Cpu}, Memory: [2]float64{r.MemoryFree, r.Memory},
			GPU: [2]int{int(r.GpuFree), int(r.Gpu)}, NodeList: nodes, RoundTrip: r.LatencyMs,
		})
		for _, a := range r.Apps {
			p := PlaceStatus{
				Cluster: name, Workers: int(a.Workers), Done: a.Completed, Capacity: a.Capacity,
				Waiting: a.Backlog, Fits: int(a.Fits), MayAdd: int(a.MayAdd), Nodes: splitNodes(a.Placement), Problem: a.Problem,
			}
			if a.Remote {
				places[a.App] = append(places[a.App], p)
			} else {
				out.Apps = append(out.Apps, AppStatus{
					App: a.App, Home: name, Broker: a.Broker, SloMs: a.SloMs,
					Incoming: a.Incoming, Places: []PlaceStatus{p},
				})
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
	if len(s.timeline) > 0 {
		out.Timeline = slices.Clone(s.timeline)
	}
	return out
}

// UIHandler serves the embedded static web dashboard at / and delegates /api/status (and /status)
// to fetch, which must return a JSON-encoded Status payload.
func UIHandler(fetch func(context.Context) ([]byte, error)) http.Handler {
	mux := http.NewServeMux()
	serveJSON := func(w http.ResponseWriter, r *http.Request) {
		raw, err := fetch(r.Context())
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(raw)
	}
	mux.HandleFunc("/api/status", serveJSON)
	mux.HandleFunc("/status", serveJSON)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/ui" && r.URL.Path != "/ui/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(uiHTML)
	})
	return mux
}

// ServeHTTP serves the status JSON at /status, /api/status (and / for non-browser clients), and
// serves the embedded read-only web UI at /ui and to browsers hitting /.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	wantsUI := r.URL.Path == "/ui" || r.URL.Path == "/ui/" ||
		(r.URL.Path == "/" && strings.Contains(r.Header.Get("Accept"), "text/html"))
	if wantsUI {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(uiHTML)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(s.Status(time.Now()))
}
