package capacity

import (
	"fmt"
	"math"
)

// GPUProfile describes a warmed serial inference worker with exclusive GPU
// access. The cycle includes the input transfer, inference and result commit.
// Keep model, precision, clip distribution and batch size fixed across runs.
type GPUProfile struct {
	Device         string  `json:"device"`
	ServiceSeconds float64 `json:"service_seconds"`
	CycleSeconds   float64 `json:"cycle_seconds"`
}

func MeasureGPU(device string, wallSeconds float64, serviceMS []float64) (GPUProfile, error) {
	if device == "" || len(serviceMS) == 0 || !positive(wallSeconds) {
		return GPUProfile{}, fmt.Errorf("missing GPU sample")
	}
	var total float64
	for _, ms := range serviceMS {
		if !positive(ms) {
			return GPUProfile{}, fmt.Errorf("invalid GPU worker time")
		}
		total += ms / 1000
	}
	if total > wallSeconds {
		return GPUProfile{}, fmt.Errorf("overlapping or incomplete serial sample")
	}
	n := float64(len(serviceMS))
	return GPUProfile{device, total / n, wallSeconds / n}, nil
}

type GPUForecast struct {
	Sustained float64        `json:"sustained_jobs_s"`
	Seconds   float64        `json:"seconds"`
	Rate      float64        `json:"jobs_s"`
	Jobs      map[string]int `json:"jobs_by_device"`
}

// ForecastGPU assumes equal jobs in a shared FIFO and no shared bottleneck.
// Each free device takes the next job. Ties follow the input order.
func ForecastGPU(devices []GPUProfile, jobs int) (GPUForecast, error) {
	var f GPUForecast
	if len(devices) == 0 || jobs <= 0 {
		return f, fmt.Errorf("empty placement or workload")
	}
	f.Jobs = make(map[string]int)
	for _, d := range devices {
		_, dup := f.Jobs[d.Device]
		if dup || d.Device == "" || !positive(d.CycleSeconds) || !positive(d.ServiceSeconds) || d.ServiceSeconds > d.CycleSeconds {
			return GPUForecast{}, fmt.Errorf("invalid or duplicate device %q", d.Device)
		}
		f.Jobs[d.Device] = 0
		f.Sustained += 1 / d.CycleSeconds
	}
	free := make([]float64, len(devices))
	for range jobs {
		i := 0
		for j := range devices {
			if free[j] < free[i] {
				i = j
			}
		}
		d := devices[i]
		f.Jobs[d.Device]++
		free[i] = float64(f.Jobs[d.Device]) * d.CycleSeconds
		f.Seconds = math.Max(f.Seconds, free[i])
	}
	f.Rate = float64(jobs) / f.Seconds
	return f, nil
}

// GPUFleet learns single-worker throughput (msg/s) per GPU model (one worker
// per GPU) and forecasts sustained throughput for candidate GPU placements.
type GPUFleet struct {
	Rates  map[string]float64 `json:"rates,omitempty"`
	Direct map[string]bool    `json:"direct,omitempty"`
}

// Observe records a confirmed saturated aggregate throughput for workers
// running on the given GPU models (one entry per worker). It updates a model's
// single-worker rate whenever all workers share one model, or when all models
// except one are already directly measured.
func (f *GPUFleet) Observe(models []string, totalRate float64) bool {
	if len(models) == 0 || !positive(totalRate) {
		return false
	}
	counts := map[string]int{}
	for _, m := range models {
		if m == "" {
			return false
		}
		counts[m]++
	}
	if len(counts) == 1 {
		for m, c := range counts {
			if f.Rates == nil {
				f.Rates = map[string]float64{}
			}
			if f.Direct == nil {
				f.Direct = map[string]bool{}
			}
			f.Rates[m] = totalRate / float64(c)
			f.Direct[m] = true
			return true
		}
	}
	var target string
	var knownRate float64
	for m, c := range counts {
		if r, ok := f.Rates[m]; ok && positive(r) && (len(f.Direct) == 0 || f.Direct[m]) {
			knownRate += float64(c) * r
			continue
		}
		if target != "" {
			return false
		}
		target = m
	}
	if target == "" {
		return false
	}
	rem := totalRate - knownRate
	if !positive(rem) {
		return false
	}
	if f.Rates == nil {
		f.Rates = map[string]float64{}
	}
	f.Rates[target] = rem / float64(counts[target])
	return true
}

// Forecast returns the expected sustained throughput (msg/s) for a placement
// described by the GPU model of each worker (one worker per GPU).
func (f GPUFleet) Forecast(models []string) (float64, error) {
	if len(models) == 0 {
		return 0, fmt.Errorf("empty GPU placement")
	}
	profiles := make([]GPUProfile, len(models))
	for i, m := range models {
		if m == "" {
			return 0, fmt.Errorf("unknown GPU model on worker %d", i)
		}
		r, ok := f.Rates[m]
		if !ok || !positive(r) {
			return 0, fmt.Errorf("unmeasured GPU model %q", m)
		}
		cycle := 1 / r
		profiles[i] = GPUProfile{
			Device:         fmt.Sprintf("%s#%d", m, i),
			ServiceSeconds: cycle,
			CycleSeconds:   cycle,
		}
	}
	res, err := ForecastGPU(profiles, len(profiles))
	if err != nil {
		return 0, err
	}
	return res.Sustained, nil
}
