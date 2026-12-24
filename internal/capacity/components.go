package capacity

import (
	"fmt"
	"strings"
)

// Mean cost per completion. A short low-rate window has less influence.
type CostMean struct {
	Mean float64 `json:"mean"`
	ACK  int64   `json:"acked"`
}

func (m *CostMean) add(x float64, n int64) {
	m.ACK += n
	m.Mean += (x - m.Mean) * float64(n) / float64(m.ACK)
}

// Path includes scheduling and client waits. It is not a wire latency.
type Path struct {
	Wait CostMean `json:"waitMS"`
	MHz  float64  `json:"mhz"`
}
type Components struct {
	// Keep the pooled mean for unseen layouts and pre-upgrade checkpoints.
	ByLayout    map[string]CostMean        `json:"cyclesByLayout,omitempty"`
	Application CostMean                   `json:"cyclesPerMessage"`
	Paths       map[string]map[string]Path `json:"nodeRedis"`
	Redis       map[string]CostMean        `json:"redisServiceMS"`
	Last        string                     `json:"lastLayout"`
}

func layout(nodes []string, redis string) string {
	local := 0
	for _, n := range nodes {
		if n == redis {
			local++
		}
	}
	if local == 0 {
		return "remote"
	}
	if local == len(nodes) {
		return "local"
	}
	return "mixed"
}

// Observe receives each completed window once. CPU and Redis counters remain
// useful even when there is no feasible fit for the unobserved delay.
func (c *Components) Observe(f Fleet, redis string, fit *PlacementProfile) {
	if f.Acked <= 0 || f.Placement == "" {
		return
	}
	if positive(f.Cycles) {
		c.Application.add(f.Cycles, f.Acked)
	}
	if redis == "" {
		return
	}
	key := layout(strings.Split(f.Placement, ","), redis)
	if positive(f.Cycles) {
		if c.ByLayout == nil {
			c.ByLayout = map[string]CostMean{}
		}
		cost := c.ByLayout[key]
		cost.add(f.Cycles, f.Acked)
		c.ByLayout[key] = cost
	}
	if positive(f.ServiceMS) {
		if c.Redis == nil {
			c.Redis = map[string]CostMean{}
		}
		v := c.Redis[key]
		v.add(f.ServiceMS, f.Acked)
		c.Redis[key] = v
	}
	if fit == nil || fit.RedisNode != redis || !positive(fit.ServiceMS) {
		return
	}
	if c.Paths == nil {
		c.Paths = map[string]map[string]Path{}
	}
	if c.Paths[key] == nil {
		c.Paths[key] = map[string]Path{}
	}
	for host, w := range fit.Workers {
		if !positive(w.ReferenceMHz) || w.DelayMS < fit.ServiceMS {
			continue
		}
		v := c.Paths[key][host]
		v.Wait.add(w.DelayMS-fit.ServiceMS, f.Acked)
		v.MHz = w.ReferenceMHz
		c.Paths[key][host] = v
	}
	if len(c.Paths[key]) > 0 {
		c.Last = key
	}
}

// Compose uses only historical observations. Fall back to the last observed
// layout when there is no matching route history. Report that fallback.
func (c Components) Compose(nodes []string, redis string) (PlacementProfile, string, error) {
	var p PlacementProfile
	key := layout(nodes, redis)
	// The target CPU history is independent of route-fit availability.
	cycles := c.ByLayout[key].Mean
	if !positive(cycles) {
		cycles = c.Application.Mean
	}
	if len(c.Paths[key]) == 0 {
		key = c.Last
	}
	if !positive(cycles) || !positive(c.Redis[key].Mean) || len(c.Paths[key]) == 0 {
		return p, key, fmt.Errorf("insufficient profile history")
	}
	p.ServiceMS = c.Redis[key].Mean
	p.RedisNode = redis
	p.Workers = map[string]Worker{}
	for host, v := range c.Paths[key] {
		if !positive(v.MHz) || v.Wait.ACK <= 0 {
			continue
		}
		p.Workers[host] = Worker{CPUms: cycles / (1000 * v.MHz), ReferenceMHz: v.MHz, Curve: []Point{{MHz: v.MHz}}, DelayMS: p.ServiceMS + v.Wait.Mean}
	}
	for _, host := range nodes {
		if _, ok := p.Workers[host]; !ok {
			return PlacementProfile{}, key, fmt.Errorf("missing route for %s", host)
		}
	}
	return p, key, nil
}
