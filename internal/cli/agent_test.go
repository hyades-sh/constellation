package cli

import (
	"crypto/tls"
	"testing"
)

func TestDecodeConsumer(t *testing.T) {
	var s consumerSpec
	err := decodeField(map[string]any{
		"deployment": "orders", "mode": "Observe", "slo": "2s", "batchSize": 5,
		"queue": map[string]any{"dedicatedDeployment": "redis", "address": "redis:6379", "secretRef": "redis-auth", "tls": true},
	}, &s)
	if err != nil || s.Deployment != "orders" || s.Mode != "Observe" || s.SLO != "2s" || s.BatchSize != 5 ||
		s.Queue.DedicatedDeployment != "redis" || s.Queue.Address != "redis:6379" || s.Queue.SecretRef != "redis-auth" || !s.Queue.TLS {
		t.Fatalf("%+v %v", s, err)
	}
}

func TestRedisOptions(t *testing.T) {
	// Plaintext without secretRef.
	opts, err := redisOptions(queueSpec{Address: "redis:6379"}, nil, -1)
	if err != nil || opts.Addr != "redis:6379" || opts.Password != "" || opts.Username != "" || opts.TLSConfig != nil || opts.MaxRetries != -1 {
		t.Fatalf("plaintext: %+v %v", opts, err)
	}

	// Missing secret fails clearly.
	if _, err := redisOptions(queueSpec{Address: "redis:6379", SecretRef: "missing"}, nil, 0); err == nil {
		t.Fatal("expected error for missing secret")
	}

	// Password + username trimmed, plus TLS with custom CA.
	ca := testCA(t)
	opts, err = redisOptions(
		queueSpec{Address: "redis:6380", SecretRef: "redis-auth", TLS: true},
		map[string][]byte{"username": []byte("app\n"), "password": []byte("s3cr3t\n"), "ca.crt": ca.Cert},
		0,
	)
	if err != nil {
		t.Fatal(err)
	}
	if opts.Username != "app" || opts.Password != "s3cr3t" || opts.TLSConfig == nil || opts.TLSConfig.RootCAs == nil || opts.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("auth+tls: %+v", opts)
	}

	// TLS with system roots (no ca.crt).
	opts, err = redisOptions(queueSpec{Address: "redis:6380", TLS: true}, nil, 0)
	if err != nil || opts.TLSConfig == nil || opts.TLSConfig.RootCAs != nil {
		t.Fatalf("system tls: %+v %v", opts, err)
	}

	// Invalid CA PEM fails clearly.
	if _, err := redisOptions(queueSpec{Address: "redis:6380", SecretRef: "bad", TLS: true}, map[string][]byte{"ca.crt": []byte("not-a-pem")}, 0); err == nil {
		t.Fatal("expected error for invalid ca.crt")
	}
}
