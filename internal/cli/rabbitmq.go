package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/transfer"
)

// Read management statistics without consuming messages or changing acknowledgments.
type rabbitBroker struct {
	client                       *http.Client
	endpoint, username, password string
	batch                        int
	queue                        transfer.RabbitQueue
}

func newRabbitBroker(q queueSpec, secret map[string][]byte, batch int) (*rabbitBroker, error) {
	host, port, err := net.SplitHostPort(q.Address)
	if err != nil || host == "" || port == "" || strings.ContainsAny(q.Address, "/?#@%\\") {
		return nil, fmt.Errorf("RabbitMQ address must be management host:port")
	}
	user, pass := string(secret["username"]), string(secret["password"])
	if user == "" || pass == "" || strings.Contains(user, ":") {
		return nil, fmt.Errorf("RabbitMQ secret %q needs username and password", q.SecretRef)
	}
	scheme := "http"
	transport := &http.Transport{IdleConnTimeout: 30 * time.Second}
	if q.TLS {
		scheme = "https"
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if pem := secret["ca.crt"]; len(pem) > 0 {
			cfg.RootCAs = x509.NewCertPool()
			if !cfg.RootCAs.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("RabbitMQ secret %q has invalid ca.crt", q.SecretRef)
			}
		}
		transport.TLSClientConfig = cfg
	}
	if q.VHost == "" {
		q.VHost = "/"
	}
	endpoint := scheme + "://" + q.Address + "/api/queues/" + url.PathEscape(q.VHost) + "/" + url.PathEscape(q.Name)
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if q.AMQPAddress != "" {
		host, port, err := net.SplitHostPort(q.AMQPAddress)
		if err != nil || host == "" || port == "" || strings.ContainsAny(q.AMQPAddress, "/?#@%\\") {
			return nil, fmt.Errorf("RabbitMQ amqpAddress must be host:port")
		}
	}
	return &rabbitBroker{client, endpoint, user, pass, batch, transfer.RabbitQueue{Address: q.AMQPAddress, Name: q.Name, VHost: q.VHost, Username: user, Password: pass, TLS: transport.TLSClientConfig}}, nil
}

func (b *rabbitBroker) Close() error { b.client.CloseIdleConnections(); return nil }

func (b *rabbitBroker) busyConsumers(context.Context) (map[string]int64, error) { return nil, nil }

func (b *rabbitBroker) sample(ctx context.Context, s reading) (reading, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.endpoint, nil)
	if err != nil {
		return s, err
	}
	req.SetBasicAuth(b.username, b.password)
	resp, err := b.client.Do(req)
	if err != nil {
		return s, fmt.Errorf("RabbitMQ queue statistics: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return s, fmt.Errorf("RabbitMQ queue statistics: HTTP %d", resp.StatusCode)
	}
	var q struct {
		Ready   *int64 `json:"messages_ready"`
		Unacked *int64 `json:"messages_unacknowledged"`
		State   string `json:"state"`
		Stats   struct {
			Publish      int64 `json:"publish"`
			Ack          int64 `json:"ack"`
			DeliverNoAck int64 `json:"deliver_no_ack"`
			GetNoAck     int64 `json:"get_no_ack"`
		} `json:"message_stats"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&q); err != nil {
		return s, fmt.Errorf("decode RabbitMQ statistics: %w", err)
	}
	if q.State != "running" || q.Ready == nil || q.Unacked == nil || *q.Ready < 0 || *q.Unacked < 0 || q.Stats.Publish < 0 || q.Stats.Ack < 0 {
		return s, fmt.Errorf("RabbitMQ queue unavailable or missing valid statistics")
	}
	if q.Stats.DeliverNoAck > 0 || q.Stats.GetNoAck > 0 {
		return s, fmt.Errorf("RabbitMQ requires explicit consumer acknowledgments")
	}
	// A new queue omits message_stats and counters with no events yet.
	s.added, s.acked = q.Stats.Publish, q.Stats.Ack
	s.lag, s.backlog = *q.Ready, *q.Ready+*q.Unacked
	s.at, s.batch = time.Now(), b.batch
	return s, nil
}
