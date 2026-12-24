package cli

import (
	"testing"
	"time"
)

func TestWindowMetrics(t *testing.T) {
	s := make([]reading, 6)
	for i := range s {
		x := &s[i]
		x.at = time.Unix(int64(i), 0)
		x.Stable = true
		x.lag = 10
		x.acked = int64(i * 10)
		x.added = int64(i * 12)
	}
	if m, ok := windowMetrics(s); !ok || !m.Saturated || m.CompletedMsgS != 10 || m.IncomingMsgS != 12 {
		t.Fatal(m)
	}
	s[2].lag = 0
	if m, ok := windowMetrics(s); !ok || m.Saturated {
		t.Fatal("empty intermediate sample")
	}
	for _, change := range []func(*reading){
		func(x *reading) { x.Identity = "replacement" },
		func(x *reading) { x.batch = 5 },
		func(x *reading) { x.acked = 0 },
		func(x *reading) { x.at = x.at.Add(3 * time.Second) },
	} {
		old := s[2]
		change(&s[2])
		if _, ok := windowMetrics(s); ok {
			t.Fatal("accepted unstable window")
		}
		s[2] = old
	}
}

func TestRedisCPUWindow(t *testing.T) {
	cpu, err := mainThreadCPU("used_cpu_user_main_thread:1.75\r\nused_cpu_sys_main_thread:0.25\r\nused_cpu_sys:11\r\n")
	if err != nil || cpu != 2 {
		t.Fatal(cpu, err)
	}
	if _, err := mainThreadCPU("used_cpu_sys:11"); err == nil {
		t.Fatal("accepted missing counters")
	}
	s := make([]reading, 6)
	for i := range s {
		s[i].Stable = true
		s[i].at = time.Unix(int64(i), 0)
		s[i].cpu = cpu + float64(i)/2
		s[i].quota = .5
		s[i].redisID = "redis"
		s[i].acked = int64(20 * i)
		s[i].lag = 20
	}
	m, ok := windowMetrics(s)
	if !ok || m.Redis == nil || m.Redis.Acked != 100 || m.Redis.CPUSeconds != 2.5 {
		t.Fatal(m)
	}
	s[2].redisID = "changed"
	if _, ok := windowMetrics(s); ok {
		t.Fatal("accepted Redis restart")
	}
}
