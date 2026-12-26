package transfer

import (
	"context"
	"net"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestRabbitProperties(t *testing.T) {
	headers := amqp.Table{"bytes": []byte{0, 255}, "string": "text", "array": []any{int16(-4), int32(12), int64(1 << 58), float32(0.5), nil, true, amqp.Decimal{Scale: 2, Value: 13}, amqp.Table{"at": time.Unix(100, 0).UTC()}}}
	d := amqp.Delivery{Body: []byte{0, 1, 255}, Headers: headers, Timestamp: time.Unix(123456, 0).UTC(), ContentType: "application/octet-stream", MessageId: "42", DeliveryMode: 2, Priority: 4, CorrelationId: "corr"}
	m, err := publication(d)
	if err != nil {
		t.Fatal(err)
	}
	p, err := publishing(m)
	if err != nil || !reflect.DeepEqual(p.Headers, headers) || !reflect.DeepEqual(p.Body, d.Body) || p.MessageId != d.MessageId || p.Timestamp != d.Timestamp || p.Priority != 4 || p.DeliveryMode != 2 || p.CorrelationId != "corr" {
		t.Fatalf("%+v %v", p, err)
	}
	if _, err := publishing(&pb.Publication{Headers: []*pb.Header{{Kind: "unknown"}}}); err == nil {
		t.Fatal("accepted invalid headers")
	}
}

func TestRabbitRegistration(t *testing.T) {
	var r RabbitReceiver
	b := &pb.RabbitBatch{App: "orders/app"}
	remove := r.Register(b.App, RabbitQueue{})
	other := r.Register(b.App, RabbitQueue{})
	if _, err := r.Publish(t.Context(), b); err == nil {
		t.Fatal("ambiguous app accepted")
	}
	remove()
	other()
	if _, err := r.Publish(t.Context(), b); err == nil {
		t.Fatal("removed app accepted")
	}
}

// Opt in with two disposable local brokers. All test queues are unique.
func TestRabbitTransferLive(t *testing.T) {
	from, to := os.Getenv("TEST_RABBIT_HOME"), os.Getenv("TEST_RABBIT_TARGET")
	if from == "" || to == "" {
		t.Skip("set TEST_RABBIT_HOME and TEST_RABBIT_TARGET to local host:port pairs")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	setup := func(addr string) (RabbitQueue, *amqp.Channel) {
		q := RabbitQueue{Address: addr, Name: "test." + newID(), Username: "guest", Password: "guest", VHost: "/"}
		var session session
		if err := session.open(ctx, q, true); err != nil {
			t.Fatal(err)
		}
		if _, err := session.ch.QueueDeclare(q.Name, true, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { session.ch.QueueDelete(q.Name, false, false, false); session.close() })
		return q, session.ch
	}
	home, in := setup(from)
	target, out := setup(to)
	var receiver RabbitReceiver
	listener := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterRabbitTransferServer(srv, &receiver)
	go srv.Serve(listener)
	defer srv.Stop()
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var forwarded atomic.Int64
	sender := RabbitSender{Queue: home, App: "shop/orders", Client: pb.NewRabbitTransferClient(conn), Forwarded: &forwarded, MaxWait: time.Second}
	var src session
	defer src.close()
	for i := range 3 {
		confirmation, err := in.PublishWithDeferredConfirmWithContext(ctx, "", home.Name, true, false, amqp.Publishing{Body: []byte{byte(i), 255}, DeliveryMode: 2, Headers: amqp.Table{"number": int32(i)}, MessageId: "id"})
		if err != nil || !confirmation.Wait() {
			t.Fatal(err)
		}
	}
	if info, err := in.QueueInspect(home.Name); err != nil || info.Messages != 3 {
		t.Fatalf("%+v %v", info, err)
	}
	// Missing destination must not consume any source messages permanently.
	if _, _, err := sender.move(ctx, &src, 3); err == nil {
		t.Fatal("missing destination succeeded")
	}
	src.close()
	if forwarded.Load() != 0 {
		t.Fatal("counted failed delivery")
	}
	unregister := receiver.Register(sender.App, target)
	defer unregister()
	if _, _, err := sender.move(ctx, &src, 0); err != nil {
		t.Fatal(err)
	}
	sender.SetRate(50)
	run, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- sender.Run(run) }()
	for forwarded.Load() != 3 && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	if err := <-done; err != nil || forwarded.Load() != 3 {
		t.Fatalf("forwarded %d: %v", forwarded.Load(), err)
	}
	if info, err := in.QueueInspect(home.Name); err != nil || info.Messages != 0 {
		t.Fatalf("source %+v %v", info, err)
	}
	seen := map[byte]bool{}
	for range 3 {
		d, ok, err := out.Get(target.Name, false)
		if err != nil || !ok || len(d.Body) != 2 || d.Body[1] != 255 || d.Headers["number"] != int32(d.Body[0]) || d.MessageId != "id" || d.DeliveryMode != 2 {
			t.Fatalf("%+v %v", d, err)
		}
		seen[d.Body[0]] = true
		if err := d.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 3 {
		t.Fatal("missing messages")
	}
}
