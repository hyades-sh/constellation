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
