package cli

import (
	"testing"
	"time"

	"github.com/kemalcanbora/constellation/internal/kube"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestRabbitCPUProfile(t *testing.T) {
	start := cpuReading{pod: kube.BrokerPod{UID: "uid", Node: "n1", Limit: 4}, at: time.Now(), nanos: 1e9, acks: 10}
	end := start
	end.at = start.at.Add(10 * time.Second)
	end.nanos += 20e9
	end.acks += 10000
	p, ok := profileRabbit(start, end, 7)
	if !ok || p.Cores != 2 || p.Cost == nil || *p.Cost != 2000 || p.Ceiling == nil || *p.Ceiling != 2000 {
		t.Fatalf("%+v", p)
	}
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	obj.SetGeneration(7)
	var raw map[string]any
	if err := decodeField(p, &raw); err != nil {
		t.Fatal(err)
	}
	obj.Object["status"] = map[string]any{"brokerCPU": raw}
	for _, tc := range []struct {
		gen   int64
		age   time.Duration
		ready bool
	}{{7, time.Second, true}, {7, time.Minute, false}, {8, time.Second, false}} {
		obj.SetGeneration(tc.gen)
		status := map[string]any{}
		rabbitProfileStatus(status, obj, end.at.Add(tc.age))
		if (status["profileState"] == "Ready") != tc.ready {
			t.Fatal(status)
		}
	}
	for _, change := range []func(*cpuReading){
		func(s *cpuReading) { s.pod.UID = "replaced" },
		func(s *cpuReading) { s.pod.Restarts++ },
		func(s *cpuReading) { s.nanos = 0 },
		func(s *cpuReading) { s.acks = 0 },
		func(s *cpuReading) { s.at = s.at.Add(time.Minute) },
	} {
		invalid := end
		change(&invalid)
		if _, ok := profileRabbit(start, invalid, 7); ok {
			t.Fatalf("invalid CPU window %+v", invalid)
		}
	}
	end.acks = start.acks
	if p, ok := profileRabbit(start, end, 7); !ok || p.Cost != nil || p.Ceiling != nil {
		t.Fatal("idle broker provided per-ack metrics")
	}
}

func TestRabbitTransferMetrics(t *testing.T) {
	samples := make([]reading, 6)
	for i := range samples {
		samples[i] = reading{Placement: kube.Placement{Stable: true, Desired: 1, Ready: 1}, batch: 1, at: time.Unix(int64(i), 0), acked: int64(i * 9), added: int64(i * 12), forwarded: int64(i * 4), ackIncludesForwarded: true, lag: 100}
	}
	if m, ok := windowMetrics(samples); !ok || m.CompletedMsgS != 5 || m.IncomingMsgS != 8 || m.Redis != nil {
		t.Fatal(m)
	}
	spec := consumerSpec{Mode: "Auto", BatchSize: 1, Queue: queueSpec{Type: "rabbitmq", Name: "orders", Address: "mq:15672", AMQPAddress: "mq:5672", SecretRef: "auth", DedicatedPod: "mq-0"}}
	spec.Forward.Address = "target:7443"
	if o, err := spec.observer("shop"); err != nil || !o.forwards {
		t.Fatalf("%+v %v", o, err)
	}
	spec.Queue.SourceApp = "shop/orders"
	if _, err := spec.observer("shop"); err == nil {
		t.Fatal("recursive transfer accepted")
	}
	spec.Forward.Address = ""
	if o, err := spec.observer("shop"); err != nil || o.forwards || !spec.foreign() || spec.app(&unstructured.Unstructured{}) != "shop/orders" {
		t.Fatalf("%+v %v", o, err)
	}
}
