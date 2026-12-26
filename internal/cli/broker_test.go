package cli

import (
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRabbitBroker(t *testing.T) {
	body := ""
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != "monitor" || p != "pass" || r.Method != "GET" || r.RequestURI != "/api/queues/%2F/orders%2Fnew%20items" {
			t.Errorf("unexpected request %s", r.RequestURI)
			w.WriteHeader(401)
			return
		}
		if body == "" {
			w.WriteHeader(403)
			return
		}
		fmt.Fprint(w, body)
	}))
	defer server.Close()
	q := queueSpec{Type: "rabbitmq", Address: server.Listener.Addr().String(), Name: "orders/new items", SecretRef: "auth", TLS: true}
	secret := map[string][]byte{"username": []byte("monitor"), "password": []byte("pass"), "ca.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})}
	b, err := newRabbitBroker(q, secret, 5)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	var samples []reading
	start := time.Now()
	for i := 0; i <= 5; i++ {
		body = fmt.Sprintf(`{"state":"running","messages_ready":%d,"messages_unacknowledged":3,"message_stats":{"publish":%d,"ack":%d}}`, 10+i, 13+3*i, 2*i)
		s, err := b.sample(t.Context(), reading{})
		if err != nil {
			t.Fatal(err)
		}
		s.at = start.Add(time.Duration(i) * time.Second)
		s.Ready, s.Desired, s.Stable = 1, 1, true
		samples = append(samples, s)
	}
	m, ok := windowMetrics(samples)
	if !ok || m.IncomingMsgS != 3 || m.CompletedMsgS != 2 || m.Backlog != 18 || samples[5].lag != 15 || m.Redis != nil || m.BatchSize != 5 {
		t.Fatalf("%+v", m)
	}
	samples[4].acked = 0
	if _, ok := windowMetrics(samples); ok {
		t.Fatal("counter reset accepted")
	}
	body = `{"state":"running","messages_ready":0,"messages_unacknowledged":0}`
	if _, err := b.sample(t.Context(), reading{}); err != nil {
		t.Fatal(err)
	}
	for _, body = range []string{"", "{", `{"state":"running"}`, `{"state":"running","messages_ready":0,"messages_unacknowledged":0,"message_stats":{"deliver_no_ack":1}}`} {
		if _, err := b.sample(t.Context(), reading{}); err == nil {
			t.Fatalf("accepted %q", body)
		}
	}
}

func TestBrokerSelection(t *testing.T) {
	spec := consumerSpec{Mode: "Auto", BatchSize: 5, Queue: queueSpec{Type: "rabbitmq", Name: "orders", Address: "mq:15672", SecretRef: "monitor"}}
	o, err := spec.observer("orders")
	if err != nil || o.forwards || o.redisDeploy != "" {
		t.Fatalf("%+v %v", o, err)
	}
	if _, err := redisOptions(spec.Queue, nil, 0); err == nil {
		t.Fatal("RabbitMQ accepted by Redis")
	}
	spec.Forward.Address = "remote"
	if _, err := spec.observer("orders"); err == nil {
		t.Fatal("RabbitMQ forwarding accepted without amqpAddress")
	}
	for _, kind := range []string{"", "redis"} {
		spec.Queue = queueSpec{Type: kind, Stream: "orders", Group: "workers"}
		if o, err := spec.observer("orders"); err != nil || !o.forwards {
			t.Fatalf("Redis %q: %v", kind, err)
		}
	}
}
