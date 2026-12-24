package capacity

import (
	"encoding/json"
	"math"
	"testing"
)

func TestComponentHistory(t *testing.T) {
	var c Components
	f := Fleet{Placement: "a,b", Acked: 20, Cycles: 600000, ServiceMS: .1}
	p := PlacementProfile{RedisNode: "a", ServiceMS: .1, Workers: map[string]Worker{"b": {ReferenceMHz: 1000, DelayMS: 1.1}}}
	c.Observe(f, "a", &p)
	remote := []string{"b", "b"}
	_, key, err := c.Compose(remote, "a")
	if err != nil || key != "mixed" {
		t.Fatal(key, err)
	}
	f.Placement = "b,b"
	f.Cycles = 900000
	f.Acked = 10
	f.ServiceMS = .2
	p.ServiceMS = .2
	p.Workers["b"] = Worker{ReferenceMHz: 2000, DelayMS: 2.2}
	c.Observe(f, "a", &p)
	data, e := json.Marshal(c)
	if e != nil {
		t.Fatal(e)
	}
	var restored Components
	if err = json.Unmarshal(data, &restored); err != nil {
		t.Fatal(err)
	}
	model, key, err := restored.Compose(remote, "a")
	if err != nil || key != "remote" || model.ServiceMS != .2 || model.Workers["b"].DelayMS != 2.2 || math.Abs(model.Workers["b"].CPUms-.45) > 1e-10 {
		t.Fatal(model, key, err)
	}
	if restored.Paths["mixed"]["b"].Wait.Mean != 1 || restored.Redis["mixed"].Mean != .1 {
		t.Fatal("mixed observations overwritten")
	}
	if _, _, err = restored.Compose([]string{"unknown"}, "a"); err == nil {
		t.Fatal("invented a path")
	}
}

func TestLayoutCPUWithoutPathAndUpgrade(t *testing.T) {
	var c Components
	fit := PlacementProfile{RedisNode: "r", ServiceMS: .1, Workers: map[string]Worker{"r": {ReferenceMHz: 1000, DelayMS: 1}, "b": {ReferenceMHz: 1000, DelayMS: 1}}}
	for _, f := range []Fleet{{Placement: "r,b", Acked: 20, Cycles: 600000, ServiceMS: .1}, {Placement: "r", Acked: 10, Cycles: 400000, ServiceMS: .1}, {Placement: "r", Acked: 30, Cycles: 800000, ServiceMS: .1}} {
		c.Observe(f, "r", &fit)
	}
	c.Observe(Fleet{Placement: "b", Acked: 20, Cycles: 900000, ServiceMS: .1}, "r", nil)
	for _, tc := range []struct {
		nodes []string
		want  float64
	}{{[]string{"r"}, .7}, {[]string{"r", "b"}, .6}, {[]string{"b"}, .9}} {
		p, _, e := c.Compose(tc.nodes, "r")
		if e != nil || math.Abs(p.Workers[tc.nodes[0]].CPUms-tc.want) > 1e-10 {
			t.Fatal(p, e)
		}
	}
	c.ByLayout = nil
	p, _, e := c.Compose([]string{"r"}, "r")
	if e != nil || p.Workers["r"].CPUms != c.Application.Mean/1e6 {
		t.Fatal(p, e)
	}
}
