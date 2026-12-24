// Package nodecollector samples Linux host counters without changing host settings.
package nodecollector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Stats struct {
	Count int     `json:"samples"`
	Min   float64 `json:"min"`
	Mean  float64 `json:"mean"`
	Max   float64 `json:"max"`
}

func (s *Stats) Add(v float64) {
	if s.Count == 0 || v < s.Min {
		s.Min = v
	}
	if s.Count == 0 || v > s.Max {
		s.Max = v
	}
	s.Count++
	s.Mean += (v - s.Mean) / float64(s.Count)
}

type Policy struct {
	CPUs      string  `json:"cpus"`
	Governor  string  `json:"governor"`
	MinKHz    *uint64 `json:"min_khz"`
	MaxKHz    *uint64 `json:"max_khz"`
	Frequency Stats   `json:"frequency_mhz"`
}
type Report struct {
	Node      string             `json:"node"`
	Start     time.Time          `json:"start"`
	Seconds   float64            `json:"seconds"`
	Policies  map[string]*Policy `json:"policies"`
	Busy      map[string]*Stats  `json:"busy_pct"`
	Wait      map[string]float64 `json:"runqueue_wait_ms"`
	Pressure  *float64           `json:"cpu_some_pct"`
	Switches  *uint64            `json:"context_switches"`
	Available Stats              `json:"available_mib"`
	Thermal   map[string]*Stats  `json:"cpu_celsius"`
}

func read(path string) string {
	data, _ := os.ReadFile(path)
	return strings.TrimSpace(string(data))
}
func number(raw string) *uint64 {
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return nil
	}
	return &v
}
func delta(a, b *uint64) *uint64 {
	if a == nil || b == nil || *b < *a {
		return nil
	}
	d := *b - *a
	return &d
}

type ticks struct{ total, idle uint64 }
type snapshot struct {
	cpus               map[string]ticks
	wait               map[string]uint64
	switches, pressure *uint64
}

func parseCPU(fields []string) (ticks, bool) {
	var t ticks
	if len(fields) < 9 {
		return t, false
	}
	// guest time is already included in user/nice.
	for i, s := range fields[1:9] {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return ticks{}, false
		}
		t.total += v
		if i == 3 || i == 4 {
			t.idle += v
		}
	}
	return t, true
}

func counters(sched bool) (snapshot, error) {
	s := snapshot{cpus: map[string]ticks{}}
	for _, line := range strings.Split(read("/proc/stat"), "\n") {
		if strings.HasPrefix(line, "cpu") {
			fields := strings.Fields(line)
			if t, ok := parseCPU(fields); ok {
				s.cpus[fields[0]] = t
			}
		} else if strings.HasPrefix(line, "ctxt ") {
			s.switches = number(strings.TrimSpace(line[5:]))
		}
	}
	if _, ok := s.cpus["cpu"]; !ok {
		return s, fmt.Errorf("cannot read CPU counters from /proc/stat")
	}
	if sched {
		for _, line := range strings.Split(read("/proc/schedstat"), "\n") {
			f := strings.Fields(line)
			if len(f) >= 10 && strings.HasPrefix(f[0], "cpu") {
				if v := number(f[8]); v != nil {
					if s.wait == nil {
						s.wait = map[string]uint64{}
					}
					s.wait[f[0]] = *v
				}
			}
		}
	}
	return s, nil
}

func pressure() *uint64 {
	for _, l := range strings.Split(read("/proc/pressure/cpu"), "\n") {
		if strings.HasPrefix(l, "some ") {
			_, v, ok := strings.Cut(l, "total=")
			if ok {
				return number(v)
			}
		}
	}
	return nil
}

func (r *Report) slow() {
	for _, l := range strings.Split(read("/proc/meminfo"), "\n") {
		if strings.HasPrefix(l, "MemAvailable:") {
			if f := strings.Fields(l); len(f) > 1 {
				if v := number(f[1]); v != nil {
					r.Available.Add(float64(*v) / 1024)
				}
			}
		}
	}
	zones, _ := filepath.Glob("/sys/class/thermal/thermal_zone*")
	for _, z := range zones {
		name := read(z + "/type")
		if !strings.Contains(strings.ToLower(name), "cpu") {
			continue
		}
		if v, err := strconv.Atoi(read(z + "/temp")); err == nil && v > -100000 {
			key := filepath.Base(z) + "/" + name
			if r.Thermal[key] == nil {
				r.Thermal[key] = &Stats{}
			}
			r.Thermal[key].Add(float64(v) / 1000)
		}
	}
}

func busy(a, b ticks) (float64, bool) {
	if b.total <= a.total || b.idle < a.idle || b.idle-a.idle > b.total-a.total {
		return 0, false
	}
	return 100 * float64((b.total-a.total)-(b.idle-a.idle)) / float64(b.total-a.total), true
}

const base = "/sys/devices/system/cpu/cpufreq/"

func collect(ctx context.Context, node string) (Report, error) {
	r := Report{Node: node, Policies: map[string]*Policy{}, Busy: map[string]*Stats{}, Thermal: map[string]*Stats{}}
	paths, _ := filepath.Glob(base + "policy[0-9]*")
	for _, p := range paths {
		r.Policies[filepath.Base(p)] = &Policy{CPUs: read(p + "/related_cpus"), Governor: read(p + "/scaling_governor"), MinKHz: number(read(p + "/scaling_min_freq")), MaxKHz: number(read(p + "/scaling_max_freq"))}
	}
	sched := read("/proc/sys/kernel/sched_schedstats") == "1"
	first, err := counters(sched)
	if err != nil {
		return r, err
	}
	first.pressure = pressure()
	prev := first
	start := time.Now()
	r.Start = start.UTC()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	var lastCPU, lastSlow time.Duration
	for {
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case now := <-tick.C:
			elapsed := now.Sub(start)
			for name, p := range r.Policies {
				if v := number(read(base + name + "/scaling_cur_freq")); v != nil {
					p.Frequency.Add(float64(*v) / 1000)
				}
			}
			if elapsed/time.Second > lastSlow/time.Second {
				r.slow()
				lastSlow = elapsed
			}
			if elapsed/(100*time.Millisecond) > lastCPU/(100*time.Millisecond) {
				next, err := counters(sched)
				if err != nil {
					return r, err
				}
				for key, b := range next.cpus {
					if a, ok := prev.cpus[key]; ok {
						if v, ok := busy(a, b); ok {
							if r.Busy[key] == nil {
								r.Busy[key] = &Stats{}
							}
							r.Busy[key].Add(v)
						}
					}
				}
				prev = next
				lastCPU = elapsed
			}
			if elapsed >= 5*time.Second {
				r.Seconds = time.Since(start).Seconds()
				r.Switches = delta(first.switches, prev.switches)
				if d := delta(first.pressure, pressure()); d != nil {
					v := float64(*d) / 1e4 / r.Seconds
					r.Pressure = &v
				}
				for key, b := range prev.wait {
					if a, ok := first.wait[key]; ok && b >= a {
						if r.Wait == nil {
							r.Wait = map[string]float64{}
						}
						r.Wait[key] = float64(b-a) / 1e6
					}
				}
				return r, nil
			}
		}
	}
}

// Run emits one JSON record per five seconds. Zero rounds means continuous operation.
func Run(ctx context.Context, w io.Writer, rounds int) error {
	if rounds < 0 {
		return fmt.Errorf("rounds must be nonnegative")
	}
	node, err := os.Hostname()
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	for i := 0; rounds == 0 || i < rounds; i++ {
		r, err := collect(ctx, node)
		if err != nil {
			return err
		}
		if err = enc.Encode(r); err != nil {
			return err
		}
	}
	return nil
}
