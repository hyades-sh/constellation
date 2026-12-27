package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
)

func TestStatusIncludesNodesGPUsBrokerAndTimeline(t *testing.T) {
	s := NewServer(5 * time.Second)
	s.started = time.Now().Add(-time.Minute)
	_, err := s.Exchange(context.Background(), &pb.Report{
		Cluster: "lab", Address: "100.64.0.2:7443", Nodes: 1, Cpu: 12, CpuFree: 8, Memory: 32 << 30, MemoryFree: 20 << 30,
		Gpu: 1, GpuFree: 0,
		NodeList: []*pb.NodeInfo{{
			Name: "agx13", Arch: "arm64", Ready: true, Schedulable: true,
			Cpu: 12, CpuFree: 8, Memory: 32 << 30, MemoryFree: 20 << 30,
			Gpu: 1, GpuFree: 0, GpuModel: "Orin-ga10b", Pods: 10, MaxPods: 110,
			CpuLoadPct: 24.5, MemoryLoadPct: 41.0, GpuLoadPct: 92.3,
		}},
		Apps: []*pb.App{{
			App: "shop/orders", Broker: "rabbitmq", SloMs: 2000,
			Incoming: 120, Completed: 120, Capacity: 150, Workers: 1, Placement: "agx13",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	st := s.Status(time.Now())
	if len(st.Clusters) != 1 || st.Clusters[0].GPU != [2]int{0, 1} || len(st.Clusters[0].NodeList) != 1 || st.Clusters[0].NodeList[0].GPUModel != "Orin-ga10b" {
		t.Fatalf("unexpected cluster status: %+v", st.Clusters)
	}
	n0 := st.Clusters[0].NodeList[0]
	if n0.GPULoadPct == nil || *n0.GPULoadPct != 92.3 || n0.CPULoadPct == nil || *n0.CPULoadPct != 24.5 {
		t.Fatalf("unexpected live load fields: %+v", n0)
	}
	if optPct(-1) != nil {
		t.Fatal("negative load must omit field")
	}
	if len(st.Apps) != 1 || st.Apps[0].Broker != "rabbitmq" || st.Apps[0].SloMs != 2000 || len(st.Apps[0].Places[0].Nodes) != 1 || st.Apps[0].Places[0].Nodes[0] != "agx13" {
		t.Fatalf("unexpected app status: %+v", st.Apps)
	}
	if len(st.Timeline) != 1 || st.Timeline[0].Apps["shop/orders"].Incoming != 120 {
		t.Fatalf("unexpected timeline: %+v", st.Timeline)
	}

	// Timeline ring buffer must stay capped at maxTimelinePoints.
	s.mu.Lock()
	base := time.Now()
	for i := 1; i <= maxTimelinePoints+20; i++ {
		s.recordTimeline(base.Add(time.Duration(i) * 5 * time.Second))
	}
	gotLen := len(s.timeline)
	s.mu.Unlock()
	if gotLen != maxTimelinePoints {
		t.Fatalf("timeline len=%d, want %d", gotLen, maxTimelinePoints)
	}
}

func TestServeHTTPAndUIHandler(t *testing.T) {
	s := NewServer(5 * time.Second)

	// Non-browser client hitting / or /status gets JSON.
	for _, path := range []string{"/", "/status", "/api/status"} {
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("%s content-type=%q", path, ct)
		}
		var st Status
		if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
			t.Fatalf("%s invalid json: %v", path, err)
		}
	}

	// Browser hitting / or /ui gets the embedded HTML dashboard.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept", "text/html,application/xhtml+xml")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") || !strings.Contains(rec.Body.String(), "Constellation") {
		t.Fatalf("browser / returned ct=%q len=%d", ct, rec.Body.Len())
	}

	// UIHandler proxies /api/status and reports 502 JSON on fetch errors.
	h := UIHandler(func(context.Context) ([]byte, error) { return nil, errors.New("hub unreachable") })
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/status", nil))
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "hub unreachable") {
		t.Fatalf("expected 502 error JSON, got %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Live Cluster Topology") {
		t.Fatalf("UIHandler / failed: %d", rec.Code)
	}
}
