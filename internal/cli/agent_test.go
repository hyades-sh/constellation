package cli

import "testing"

func TestDecodeConsumer(t *testing.T) {
	var s consumerSpec
	err := decodeField(map[string]any{"deployment": "orders", "mode": "Observe", "slo": "2s", "batchSize": 5, "queue": map[string]any{"dedicatedDeployment": "redis", "address": "redis:6379"}}, &s)
	if err != nil || s.Deployment != "orders" || s.Mode != "Observe" || s.SLO != "2s" || s.BatchSize != 5 || s.Queue.DedicatedDeployment != "redis" || s.Queue.Address != "redis:6379" {
		t.Fatalf("%+v %v", s, err)
	}
}
