package cli

import (
	"context"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/keepalive"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kemalcanbora/constellation/internal/transfer"
	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
)

const (
	receiveAddress = ":7443"
	// largestBatch bounds one call between agents, in bytes.
	largestBatch = 64 << 20
	// forwardAnnotation holds how many messages per second leave for spec.forward.address if there is no
	// hub. It is an annotation because a new Consumer generation would discard the learned capacity.
	forwardAnnotation = "constellation.io/forward-per-second"
)

// streamSet holds the streams that Consumers of this namespace read, with their consumer groups.
type streamSet struct {
	rabbit transfer.RabbitReceiver
	now    atomic.Pointer[map[string]string]
}

func (s *streamSet) update(consumers []unstructured.Unstructured) {
	next := map[string]string{}
	for i := range consumers {
		if name, _, _ := unstructured.NestedString(consumers[i].Object, "spec", "queue", "stream"); name != "" {
			next[name], _, _ = unstructured.NestedString(consumers[i].Object, "spec", "queue", "group")
		}
	}
	s.now.Store(&next)
}

func (s *streamSet) group(stream string) (string, error) {
	now := s.now.Load()
	if now == nil {
		return "", fmt.Errorf("the agent is starting")
	}
	return (*now)[stream], nil
}

// receive serves the configured brokers on the same agent connection.
func (a agent) receive(ctx context.Context, redisAddress string) error {
	listener, err := net.Listen("tcp", receiveAddress)
	if err != nil {
		return err
	}
	var r *redis.Client
	if redisAddress != "" {
		r = redis.NewClient(&redis.Options{Addr: redisAddress, ContextTimeoutEnabled: true})
	}
	server := grpc.NewServer(append(a.peers.wire.server(), grpc.MaxRecvMsgSize(largestBatch), allowPings)...)
	group := a.streams.group
	if r == nil {
		group = func(string) (string, error) { return "", nil }
	}
	pb.RegisterTransferServer(server, &transfer.Receiver{Redis: r, Group: group})
	if os.Getenv("RECEIVE_RABBITMQ") == "true" {
		pb.RegisterRabbitTransferServer(server, &a.streams.rabbit)
	}
	go func() {
		<-ctx.Done()
		server.GracefulStop()
		if r != nil {
			r.Close()
		}
	}()
	go func() {
		if err := server.Serve(listener); err != nil {
			log.Fatalf("receiver: %v", err)
		}
	}()
	log.Printf("receiving work on %s (Redis=%t RabbitMQ=%t)", receiveAddress, r != nil, os.Getenv("RECEIVE_RABBITMQ") == "true")
	return nil
}

// pings notice a connection that died silently: the proxy into the network keeps its own side open.
var (
	pings      = grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 20 * time.Second, Timeout: 10 * time.Second, PermitWithoutStream: true})
	allowPings = grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true})
)

// dial tries a lost connection again at least every 5 seconds, not every two minutes as by default.
func (w *wire) dial(address, role string) (*grpc.ClientConn, error) {
	retry := backoff.DefaultConfig
	retry.MaxDelay = 5 * time.Second
	return grpc.NewClient(address, append(w.options(role), pings,
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: retry, MinConnectTimeout: 5 * time.Second}),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(largestBatch)))...)
}

// peers holds one connection to the agent of each other cluster.
type peers struct {
	wire    wire
	mu      sync.Mutex
	clients map[string]pb.TransferClient
}

func (p *peers) client(address string) (pb.TransferClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.clients[address]; ok {
		return c, nil
	}
	conn, err := p.wire.dial(address, agentRole)
	if err != nil {
		return nil, err
	}
	if p.clients == nil {
		p.clients = map[string]pb.TransferClient{}
	}
	p.clients[address] = pb.NewTransferClient(conn)
	return p.clients[address], nil
}

type rateSender interface {
	SetRate(float64)
	Run(context.Context) error
}

// router sends work of one application to other clusters, with one sender for each.
type router struct {
	rabbit             *transfer.RabbitQueue
	forwarded          atomic.Int64
	ctx                context.Context
	redis              *redis.Client
	stream, group, app string
	peers              *peers
	maxWait            time.Duration

	mu      sync.Mutex
	ready   bool
	senders map[string]rateSender // by address
}

// route starts the router of a Consumer; nil if nothing may leave. It first returns what an earlier agent
// took and did not finish. The router stops with ctx.
func (a agent) route(ctx context.Context, obj *unstructured.Unstructured) *router {
	var spec consumerSpec
	if decodeField(obj.Object["spec"], &spec) != nil || spec.foreign() || a.hub == nil && spec.Forward.Address == "" {
		return nil
	}
	slo, err := time.ParseDuration(spec.SLO)
	if err != nil {
		return nil // observe reports it
	}
	r := &router{ctx: ctx, app: spec.app(obj), maxWait: slo / 2, stream: spec.Queue.Stream, group: spec.Queue.Group, peers: a.peers, senders: map[string]rateSender{}}
	if !spec.Queue.redis() {
		o, err := spec.observer(obj.GetNamespace())
		if err != nil || !o.forwards {
			return nil
		}
		b, err := a.openBroker(ctx, o, spec.Queue)
		if err != nil {
			log.Printf("%s router: %v", r.app, err)
			return nil
		}
		defer b.Close()
		r.rabbit = &b.(*rabbitBroker).queue
		r.ready = true
		if a.hub != nil {
			a.hub.route(obj.GetName(), r)
		}
		return r
	}
	r.redis, err = a.redisClient(ctx, obj.GetNamespace(), spec.Queue, 0)
	if err != nil {
		log.Printf("%s router: %v", r.app, err)
		return nil
	}
	go func() {
		transfer.Recover(ctx, r.redis, r.stream, r.group)
		r.mu.Lock()
		r.ready = true
		r.mu.Unlock()
		<-ctx.Done()
		r.redis.Close()
	}()
	if a.hub != nil {
		a.hub.route(obj.GetName(), r)
	}
	return r
}

// set changes how many messages per second go to each address; to all others none.
func (r *router) set(rates map[string]float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.ready {
		return
	}
	for address := range rates {
		if r.senders[address] != nil {
			continue
		}
		if r.rabbit != nil {
			if rates[address] <= 0 {
				continue
			}
			conn, err := r.peers.wire.dial(address, agentRole)
			if err != nil {
				log.Printf("%s: RabbitMQ peer: %v", r.app, err)
				continue
			}
			sender := &transfer.RabbitSender{Queue: *r.rabbit, App: r.app, Client: pb.NewRabbitTransferClient(conn), MaxWait: r.maxWait, Forwarded: &r.forwarded}
			r.senders[address] = sender
			go func() { defer conn.Close(); _ = sender.Run(r.ctx) }()
			continue
		}
		client, err := r.peers.client(address)
		if err != nil {
			log.Printf("%s: forward to %s: %v", r.app, address, err)
			continue
		}
		s := &transfer.Sender{Redis: r.redis, Stream: r.stream, Group: r.group, App: r.app, Target: address, Client: client, MaxWait: r.maxWait}
		r.senders[address] = s
		go func() {
			if err := s.Run(r.ctx); err != nil {
				log.Printf("%s: %v", r.app, err)
			}
		}()
	}
	for address, s := range r.senders {
		s.SetRate(rates[address])
	}
}

// forwardRate reads the annotation; anything but a positive number means 0.
func forwardRate(obj *unstructured.Unstructured) float64 {
	v, err := strconv.ParseFloat(obj.GetAnnotations()[forwardAnnotation], 64)
	if err != nil || !(v > 0) || math.IsInf(v, 0) {
		return 0
	}
	return v
}
