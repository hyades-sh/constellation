package cli

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kemalcanbora/constellation/internal/kube"
)

const profilerLoadPort = "7446"

// nodeLoad holds live hardware utilization measured directly from the Linux kernel.
// Negative percentages (-1) mean the metric is unavailable on this node.
type nodeLoad struct {
	Node       string  `json:"node"`
	CPULoadPct float64 `json:"cpuLoadPct"`
	MemLoadPct float64 `json:"memLoadPct"`
	GPULoadPct float64 `json:"gpuLoadPct"`
	GPUModel   string  `json:"gpuModel,omitempty"`
}

func parseProcStat(raw string) (idle, total uint64, ok bool) {
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "cpu ") {
			continue
		}
		fields := strings.Fields(line)[1:]
		if len(fields) < 4 {
			return 0, 0, false
		}
		var vals [10]uint64
		for i := 0; i < len(fields) && i < len(vals); i++ {
			v, err := strconv.ParseUint(fields[i], 10, 64)
			if err != nil {
				return 0, 0, false
			}
			vals[i] = v
			total += v
		}
		idle = vals[3] + vals[4] // idle + iowait
		return idle, total, total > 0
	}
	return 0, 0, false
}

func parseMemInfo(raw string) (float64, bool) {
	var total, avail uint64
	var gotTotal, gotAvail bool
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			if v, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				total, gotTotal = v, true
			}
		case "MemAvailable:":
			if v, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				avail, gotAvail = v, true
			}
		}
	}
	if !gotTotal || !gotAvail || total == 0 {
		return -1, false
	}
	if avail > total {
		avail = total
	}
	return float64(total-avail) / float64(total) * 100, true
}

func parseJetsonGPULoad(raw string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || v < 0 {
		return -1, false
	}
	// Jetson /sys/devices/(platform/)gpu.0/load reports 0..1000 (tenths of a percent).
	pct := v / 10.0
	if pct > 100 {
		pct = 100
	}
	return pct, true
}

func readJetsonGPULoad() float64 {
	for _, path := range []string{"/sys/devices/gpu.0/load", "/sys/devices/platform/gpu.0/load"} {
		if raw, err := os.ReadFile(path); err == nil {
			if pct, ok := parseJetsonGPULoad(string(raw)); ok {
				return pct
			}
		}
	}
	return -1
}

// parseNvidiaSMI parses CSV lines from:
// nvidia-smi --query-gpu=name,utilization.gpu --format=csv,noheader,nounits
func parseNvidiaSMI(raw string) (model string, loadPct float64, ok bool) {
	var sum float64
	var count int
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		name, utilStr, found := strings.Cut(line, ",")
		if !found {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(utilStr), 64)
		if err != nil || v < 0 {
			continue
		}
		if v > 100 {
			v = 100
		}
		if model == "" {
			model = strings.TrimSpace(name)
		}
		sum += v
		count++
	}
	if count == 0 {
		return "", -1, false
	}
	return model, sum / float64(count), true
}

func readNvidiaSMIGPU(ctx context.Context) (string, float64, bool) {
	path, err := exec.LookPath("nvidia-smi")
	if err != nil {
		return "", -1, false
	}
	call, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	out, err := exec.CommandContext(call, path, "--query-gpu=name,utilization.gpu", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return "", -1, false
	}
	return parseNvidiaSMI(string(out))
}

// serveNodeLoad runs inside the per-node profiler DaemonSet and serves real kernel CPU/RAM/GPU load
// on :7446 for the namespace agent to scrape.
func serveNodeLoad(ctx context.Context, node string) {
	var mu sync.RWMutex
	cur := nodeLoad{Node: node, CPULoadPct: -1, MemLoadPct: -1, GPULoadPct: -1, GPUModel: localGPUModel()}

	go func() {
		var prevIdle, prevTotal uint64
		var hasPrev bool
		if raw, err := os.ReadFile("/proc/stat"); err == nil {
			prevIdle, prevTotal, hasPrev = parseProcStat(string(raw))
		}
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			cpuPct := -1.0
			if raw, err := os.ReadFile("/proc/stat"); err == nil {
				if idle, total, ok := parseProcStat(string(raw)); ok {
					if hasPrev && total > prevTotal {
						dt := float64(total - prevTotal)
						di := float64(idle - prevIdle)
						if di < 0 {
							di = 0
						}
						cpuPct = max(0, min(100, (1-di/dt)*100))
					}
					prevIdle, prevTotal, hasPrev = idle, total, true
				}
			}
			memPct := -1.0
			if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
				if p, ok := parseMemInfo(string(raw)); ok {
					memPct = p
				}
			}
			gpuPct := readJetsonGPULoad()
			gpuModel := ""
			if gpuPct < 0 {
				if m, p, ok := readNvidiaSMIGPU(ctx); ok {
					gpuModel, gpuPct = m, p
				}
			}
			mu.Lock()
			cur.CPULoadPct = cpuPct
			cur.MemLoadPct = memPct
			cur.GPULoadPct = gpuPct
			if gpuModel != "" {
				cur.GPUModel = gpuModel
			} else if cur.GPUModel == "" {
				cur.GPUModel = localGPUModel()
			}
			mu.Unlock()
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/node-load", func(w http.ResponseWriter, _ *http.Request) {
		mu.RLock()
		snap := cur
		mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
	})
	srv := &http.Server{Addr: ":" + profilerLoadPort, Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("node-load server: %v", err)
	}
}

var loadClient = &http.Client{Timeout: time.Second}

// scrapeNodeLoads queries each running constellation-profiler pod in ns for real kernel CPU/RAM/GPU load.
func scrapeNodeLoads(ctx context.Context, c *kube.Client, ns string) map[string]nodeLoad {
	eps, err := c.ProfilerEndpoints(ctx, ns)
	if err != nil || len(eps) == 0 {
		return nil
	}
	out := make(map[string]nodeLoad, len(eps))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for nodeName, ip := range eps {
		wg.Add(1)
		go func(node, ip string) {
			defer wg.Done()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ip+":"+profilerLoadPort+"/node-load", nil)
			if err != nil {
				return
			}
			resp, err := loadClient.Do(req)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return
			}
			var nl nodeLoad
			if json.NewDecoder(resp.Body).Decode(&nl) == nil {
				mu.Lock()
				out[node] = nl
				mu.Unlock()
			}
		}(nodeName, ip)
	}
	wg.Wait()
	return out
}
