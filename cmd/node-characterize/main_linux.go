// Command node-characterize runs a bounded, opt-in CPU duty cycle sweep.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kemalcanbora/constellation/internal/nodecollector"
)

type profile struct{ work, wait int }

var profiles = []profile{{1, 2}, {2, 2}, {4, 2}, {6, 2}, {8, 2}, {16, 2}, {20, 20}, {50, 50}}

type result struct {
	Node                         string
	CPU                          int
	Policy, Governor, CPUs       string
	Pass, WorkMS, WaitMS, Cycles int
	ThreadMS, SleepMS, BusyPct   float64
	MHz, Celsius                 nodecollector.Stats
}

func read(file string) string {
	data, _ := os.ReadFile(file)
	return strings.TrimSpace(string(data))
}

func threadCPU() (time.Duration, error) {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_THREAD, &r); err != nil {
		return 0, err
	}
	return time.Duration(r.Utime.Nano() + r.Stime.Nano()), nil
}

// Use kernel sleep on the locked worker thread. Account for scheduler delays
// separately from the time consumed on CPU.
func cycle(p profile) (time.Duration, error) {
	// Per-burst RUSAGE_THREAD may only update on a scheduler tick.
	// Control wall time and measure actual CPU over the full profile.
	until := time.Now().Add(time.Duration(p.work) * time.Millisecond)
	for time.Now().Before(until) {
	}
	before := time.Now()
	ts := syscall.NsecToTimespec(int64(p.wait) * int64(time.Millisecond))
	for {
		var left syscall.Timespec
		err := syscall.Nanosleep(&ts, &left)
		if err == syscall.EINTR {
			ts = left
			continue
		}
		return time.Since(before), err
	}
}

func monitor(ctx context.Context, policy string, zones []string, limit float64, ready chan struct{}, out chan error, r *result) {
	// The sampler runs on a separate thread. Avoid harmonics of 2 and 50 ms.
	tick := time.NewTicker(47 * time.Millisecond)
	defer tick.Stop()
	for i := 0; ; i++ {
		if i%10 == 0 {
			peak := -1.0
			for _, path := range zones {
				v, err := strconv.Atoi(read(path))
				if err != nil || v < 0 {
					out <- fmt.Errorf("invalid temperature at %s", path)
					return
				}
				peak = max(peak, float64(v)/1000)
			}
			if peak >= limit {
				out <- fmt.Errorf("stopped at %.1f C", peak)
				return
			}
			r.Celsius.Add(peak)
		}
		v, err := strconv.Atoi(read(policy + "/scaling_cur_freq"))
		if err != nil || v <= 0 {
			out <- fmt.Errorf("invalid frequency for %s", policy)
			return
		}
		r.MHz.Add(float64(v) / 1000)
		if i == 0 {
			close(ready)
		}
		select {
		case <-ctx.Done():
			out <- nil
			return
		case <-tick.C:
		}
	}
}

func measure(ctx context.Context, policy string, zones []string, limit float64, p profile, r *result) error {
	sub, cancel := context.WithCancel(ctx)
	defer cancel()
	ready := make(chan struct{})
	done := make(chan error, 1)
	go monitor(sub, policy, zones, limit, ready, done, r)
	select {
	case <-ready:
	case err := <-done:
		return err
	}
	start := time.Now()
	cpuStart, err := threadCPU()
	if err != nil {
		return err
	}
	var slept time.Duration
	for time.Since(start) < 6*time.Second {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		wait, err := cycle(p)
		if err != nil {
			return err
		}

		slept += wait
		r.Cycles++
	}
	duration := time.Since(start)
	cpuEnd, err := threadCPU()
	if err != nil {
		return err
	}
	cpu := cpuEnd - cpuStart
	cancel()
	if err := <-done; err != nil {
		return err
	}
	r.ThreadMS = float64(cpu) / 1e6 / float64(r.Cycles)
	r.SleepMS = float64(slept) / 1e6 / float64(r.Cycles)
	r.BusyPct = 100 * float64(cpu) / float64(duration)
	return nil
}

func run(ctx context.Context, cpu int, limit float64) error {
	if cpu < 0 || !(limit > 0 && limit <= 70) {
		return fmt.Errorf("specify -cpu and a temperature limit in (0,70]")
	}
	path := fmt.Sprintf("/sys/devices/system/cpu/cpu%d/cpufreq", cpu)
	policy, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	var sensors []string
	zones, _ := filepath.Glob("/sys/class/thermal/thermal_zone*")
	for _, z := range zones {
		if strings.Contains(strings.ToLower(read(z+"/type")), "cpu") {
			sensors = append(sensors, z+"/temp")
		}
	}
	if len(sensors) == 0 {
		return fmt.Errorf("no CPU thermal zone available")
	}
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	// Only this command's worker is pinned. The OS thread exits with main.
	runtime.LockOSThread()
	if out, err := exec.Command("taskset", "-pc", strconv.Itoa(cpu), strconv.Itoa(syscall.Gettid())).CombinedOutput(); err != nil {
		return fmt.Errorf("taskset: %w %s", err, out)
	}
	enc := json.NewEncoder(os.Stdout)
	for pass := 1; pass <= 2; pass++ {
		for j := range profiles {
			i := j
			if pass == 2 {
				i = len(profiles) - 1 - j
			}
			p := profiles[i]
			r := result{Node: host, CPU: cpu, Policy: filepath.Base(policy), Governor: read(policy + "/scaling_governor"), CPUs: read(policy + "/related_cpus"), Pass: pass, WorkMS: p.work, WaitMS: p.wait}
			if err := measure(ctx, policy, sensors, limit, p, &r); err != nil {
				return err
			}
			if err := enc.Encode(r); err != nil {
				return err
			}
		}
	}
	return nil
}

func main() {
	cpu := flag.Int("cpu", -1, "logical CPU for the single test thread (required)")
	limit := flag.Float64("max-celsius", 70, "stop at this CPU temperature")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *cpu, *limit); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
