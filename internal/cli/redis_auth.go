package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

type queueSpec struct {
	Address             string `json:"address"`
	Stream              string `json:"stream"`
	Group               string `json:"group"`
	DedicatedDeployment string `json:"dedicatedDeployment"`
	SecretRef           string `json:"secretRef"`
	TLS                 bool   `json:"tls"`
}

// redisOptions builds go-redis options from the Consumer's queue spec and optional Secret data.
// Supported Secret keys: "password", optional "username", optional "ca.crt" (when TLS is enabled).
func redisOptions(q queueSpec, secret map[string][]byte, maxRetries int) (*redis.Options, error) {
	opts := &redis.Options{
		Addr:                  q.Address,
		MaxRetries:            maxRetries,
		ContextTimeoutEnabled: true,
	}
	if q.SecretRef != "" {
		if secret == nil {
			return nil, fmt.Errorf("redis secret %q not found", q.SecretRef)
		}
		if v, ok := secret["username"]; ok {
			opts.Username = strings.TrimSpace(string(v))
		}
		if v, ok := secret["password"]; ok {
			opts.Password = strings.TrimSpace(string(v))
		}
	}
	if q.TLS {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if pem, ok := secret["ca.crt"]; ok && len(pem) > 0 {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("redis secret %q has invalid ca.crt", q.SecretRef)
			}
			cfg.RootCAs = pool
		}
		opts.TLSConfig = cfg
	}
	return opts, nil
}

func (a agent) redisClient(ctx context.Context, ns string, q queueSpec, maxRetries int) (*redis.Client, error) {
	var secret map[string][]byte
	if q.SecretRef != "" {
		var err error
		secret, err = a.cluster.Secret(ctx, ns, q.SecretRef)
		if err != nil {
			return nil, fmt.Errorf("read redis secret %q: %w", q.SecretRef, err)
		}
	}
	opts, err := redisOptions(q, secret, maxRetries)
	if err != nil {
		return nil, err
	}
	return redis.NewClient(opts), nil
}
