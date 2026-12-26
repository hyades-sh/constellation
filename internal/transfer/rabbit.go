package transfer

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// RabbitQueue names a pre-provisioned queue. Never take the destination or
// broker credentials from an incoming RPC.
type RabbitQueue struct {
	Address, VHost, Name, Username, Password string
	TLS                                      *tls.Config
}

type session struct {
	conn     *amqp.Connection
	ch       *amqp.Channel
	returned chan amqp.Return
}

func (s *session) close() {
	if s.conn != nil {
		_ = s.conn.CloseDeadline(time.Now().Add(time.Second))
	}
	*s = session{}
}

func (s *session) open(ctx context.Context, q RabbitQueue, publisher bool) error {
	if s.ch != nil && !s.ch.IsClosed() && !s.conn.IsClosed() {
		return nil
	}
	s.close()
	scheme := "amqp"
	cfg := amqp.Config{Vhost: q.VHost, SASL: []amqp.Authentication{&amqp.PlainAuth{Username: q.Username, Password: q.Password}}, Heartbeat: 5 * time.Second}
	if q.TLS != nil {
		scheme = "amqps"
		cfg.TLSClientConfig = q.TLS.Clone()
	}
	cfg.Dial = func(network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{Timeout: callTimeout}).DialContext(ctx, network, addr)
		if err == nil {
			_ = c.SetDeadline(time.Now().Add(callTimeout))
		}
		return c, err
	}
	conn, err := amqp.DialConfig(scheme+"://"+q.Address+"/", cfg)
	if err != nil {
		return err
	}
	s.conn = conn
	s.ch, err = conn.Channel()
	if err == nil && publisher {
		s.returned = s.ch.NotifyReturn(make(chan amqp.Return, maxBatch))
		err = s.ch.Confirm(false)
	}
	if err != nil {
		s.close()
	}
	return err
}

// RabbitReceiver accepts only explicitly registered remote Consumers.
type RabbitReceiver struct {
	pb.UnimplementedRabbitTransferServer
	mu      sync.RWMutex
	targets map[string]map[*rabbitTarget]bool
}

type rabbitTarget struct {
	mu      sync.Mutex
	active  bool
	queue   RabbitQueue
	session session
	backlog queue
}

func (r *RabbitReceiver) Register(app string, q RabbitQueue) func() {
	t := &rabbitTarget{queue: q, active: true}
	r.mu.Lock()
	if r.targets == nil {
		r.targets = make(map[string]map[*rabbitTarget]bool)
	}
	if r.targets[app] == nil {
		r.targets[app] = make(map[*rabbitTarget]bool)
	}
	r.targets[app][t] = true
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.targets[app], t)
		if len(r.targets[app]) == 0 {
			delete(r.targets, app)
		}
		r.mu.Unlock()
		t.mu.Lock()
		defer t.mu.Unlock()
		t.active = false
		t.session.close()
	}
}

func (r *RabbitReceiver) Publish(ctx context.Context, b *pb.RabbitBatch) (*pb.Receipt, error) {
	if b.App == "" || len(b.Messages) > maxBatch {
		return nil, status.Error(codes.InvalidArgument, "invalid RabbitMQ batch")
	}
	r.mu.RLock()
	var target *rabbitTarget
	if len(r.targets[b.App]) == 1 {
		for t := range r.targets[b.App] {
			target = t
		}
	}
	r.mu.RUnlock()
	if target == nil {
		return nil, status.Error(codes.NotFound, "expected one RabbitMQ receiver for this application")
	}
	target.mu.Lock()
	defer target.mu.Unlock()
	if !target.active || ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "inactive RabbitMQ target")
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	wait, err := target.store(ctx, b.Messages)
	if err != nil {
		target.session.close()
		return nil, status.Errorf(codes.Unavailable, "RabbitMQ publish: %v", err)
	}
	return &pb.Receipt{WaitSeconds: wait}, nil
}

func (t *rabbitTarget) store(ctx context.Context, msgs []*pb.Publication) (float64, error) {
	s := &t.session
	if err := s.open(ctx, t.queue, true); err != nil {
		return 0, err
	}
	conn := s.conn
	stop := context.AfterFunc(ctx, func() { _ = conn.CloseDeadline(time.Now()) })
	defer stop()
	info, err := s.ch.QueueInspect(t.queue.Name)
	if err != nil {
		return 0, err
	}
	confirms := make([]*amqp.DeferredConfirmation, 0, len(msgs))
	for _, m := range msgs {
		p, err := publishing(m)
		if err != nil {
			return 0, err
		}
		confirmation, err := s.ch.PublishWithDeferredConfirmWithContext(ctx, "", t.queue.Name, true, false, p)
		if err != nil {
			return 0, err
		}
		confirms = append(confirms, confirmation)
	}
	for _, confirmation := range confirms {
		ok, err := confirmation.WaitContext(ctx)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, fmt.Errorf("negative publisher confirmation")
		}
		// RabbitMQ sends basic.return before the confirm for an unroutable mandatory publish.
		select {
		case <-s.returned:
			return 0, fmt.Errorf("unroutable publication")
		default:
		}
	}
	t.backlog.stored += int64(len(msgs))
	return t.backlog.wait(time.Now(), int64(info.Messages+len(msgs))), nil
}

type RabbitSender struct {
	Queue     RabbitQueue
	App       string
	Client    pb.RabbitTransferClient
	MaxWait   time.Duration
	Forwarded *atomic.Int64
	rate      atomic.Uint64
}

func (s *RabbitSender) SetRate(rate float64) { s.rate.Store(math.Float64bits(max(0, rate))) }

func (s *RabbitSender) Run(ctx context.Context) error {
	var src session
	defer src.close()
	var tokens, wait float64
	last := time.Now()
	probe := true
	for ctx.Err() == nil {
		sleep(ctx, pause)
		rate := math.Float64frombits(s.rate.Load())
		now := time.Now()
		if rate <= 0 {
			tokens, last, probe = 0, now, true
			src.close()
			continue
		}
		tokens = min(tokens+now.Sub(last).Seconds()*rate, maxBatch)
		last = now
		if tokens < 1 {
			continue
		}
		n := int(tokens)
		if probe || wait > s.MaxWait.Seconds() {
			n = 0
		}
		sent, delay, err := s.move(ctx, &src, n)
		if err != nil {
			// Closing a manual-ack channel requeues every unconfirmed delivery.
			src.close()
			if ctx.Err() == nil {
				log.Printf("%s: RabbitMQ transfer: %v", s.App, err)
			}
			sleep(ctx, probeEvery)
			tokens, last, probe = 0, time.Now(), true
			continue
		}
		wait, probe = delay, false
		tokens -= float64(sent)
		if sent < n || wait > s.MaxWait.Seconds() {
			tokens = min(tokens, 1)
		}
	}
	return nil
}

func (s *RabbitSender) move(ctx context.Context, src *session, n int) (int, float64, error) {
	batch := &pb.RabbitBatch{App: s.App}
	var tag uint64
	if n > 0 {
		if err := src.open(ctx, s.Queue, false); err != nil {
			return 0, 0, err
		}
		conn := src.conn
		stop := context.AfterFunc(ctx, func() { _ = conn.CloseDeadline(time.Now()) })
		defer stop()
		size := 0
		for range n {
			d, ok, err := src.ch.Get(s.Queue.Name, false)
			if err != nil {
				return 0, 0, err
			}
			if !ok {
				break
			}
			m, err := publication(d)
			if err != nil {
				return 0, 0, err
			}
			batch.Messages = append(batch.Messages, m)
			tag = d.DeliveryTag
			size += proto.Size(m)
			if size >= 4<<20 {
				break
			}
		}
		if tag == 0 {
			return 0, 0, nil
		}
	}
	call, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	receipt, err := s.Client.Publish(call, batch)
	if err != nil {
		return 0, 0, err
	}
	if tag != 0 {
		if err = src.ch.Ack(tag, true); err != nil {
			return 0, 0, err
		}
		s.Forwarded.Add(int64(len(batch.Messages)))
	}
	return len(batch.Messages), receipt.WaitSeconds, nil
}
