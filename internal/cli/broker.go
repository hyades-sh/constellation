package cli

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

type queueSpec struct {
	AMQPAddress         string `json:"amqpAddress"`
	SourceApp           string `json:"sourceApp"`
	DedicatedPod        string `json:"dedicatedPod"`
	Type                string `json:"type"`
	Name                string `json:"name"`
	VHost               string `json:"vhost"`
	Address             string `json:"address"`
	Stream              string `json:"stream"`
	Group               string `json:"group"`
	DedicatedDeployment string `json:"dedicatedDeployment"`
	SecretRef           string `json:"secretRef"`
	TLS                 bool   `json:"tls"`
}

func (q queueSpec) redis() bool { return q.Type == "" || q.Type == "redis" }

// A broker supplies cumulative counters for the current worker placement.
// Each Consumer owns one connection pool for its lifetime.
type broker interface {
	sample(context.Context, reading) (reading, error)
	busyConsumers(context.Context) (map[string]int64, error)
	Close() error
}

type redisBroker struct {
	*redis.Client
	observer
}

func (b redisBroker) busyConsumers(ctx context.Context) (map[string]int64, error) {
	cs, err := b.XInfoConsumers(ctx, b.stream, b.group).Result()
	if err != nil {
		return nil, err
	}
	busy := make(map[string]int64)
	for _, c := range cs {
		if c.Pending > 0 {
			busy[c.Name] = c.Pending
		}
	}
	return busy, nil
}

func (a agent) openBroker(ctx context.Context, o observer, q queueSpec) (broker, error) {
	if q.redis() {
		r, err := a.redisClient(ctx, o.ns, q, -1)
		if err != nil {
			return nil, err
		}
		return redisBroker{r, o}, nil
	}
	if q.Type != "rabbitmq" {
		return nil, fmt.Errorf("unknown queue type %q", q.Type)
	}
	secret, err := a.cluster.Secret(ctx, o.ns, q.SecretRef)
	if err != nil {
		return nil, fmt.Errorf("read RabbitMQ secret %q: %w", q.SecretRef, err)
	}
	return newRabbitBroker(q, secret, o.groupBatch)
}
