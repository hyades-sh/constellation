package transfer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
)

// These tests need a real Redis: CONSTELLATION_TEST_REDIS=localhost:6379 go test ./internal/transfer
// They use two of its databases as the two clusters and only touch keys of their own.
type lab struct {
	t           *testing.T
	home, away  *redis.Client
	stream, app string
	server      *grpc.Server
	addr        string
	fail        atomic.Int32 // answers to lose after the batch was stored
	sender      *Sender
}

func newLab(t *testing.T) *lab {
	addr := os.Getenv("CONSTELLATION_TEST_REDIS")
	if addr == "" {
		t.Skip("CONSTELLATION_TEST_REDIS is not set")
	}
	name := "transfer-test-" + newID()
	l := &lab{t: t, stream: name, app: "ns/" + name,
		home: redis.NewClient(&redis.Options{Addr: addr, DB: 0}), away: redis.NewClient(&redis.Options{Addr: addr, DB: 1})}
	ctx := context.Background()
	if err := l.home.XGroupCreateMkStream(ctx, l.stream, "workers", "0").Err(); err != nil {
		t.Fatal(err)
	}
	l.listen("127.0.0.1:0")
	conn, err := grpc.NewClient(l.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	l.sender = &Sender{Redis: l.home, Stream: l.stream, Group: "workers", App: l.app, Target: "b", Client: pb.NewTransferClient(conn), MaxWait: 1000 * time.Hour}
	t.Cleanup(func() {
		l.server.Stop()
		conn.Close()
		for _, r := range []*redis.Client{l.home, l.away} {
			for _, key := range r.Keys(ctx, "*"+name+"*").Val() {
				r.Del(ctx, key)
			}
			r.Close()
		}
	})
	return l
}

func (l *lab) listen(addr string) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		l.t.Fatal(err)
	}
	l.addr = lis.Addr().String()
	l.server = grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		res, err := h(ctx, req)
		if err == nil && len(req.(*pb.Batch).Messages) > 0 && l.fail.Add(-1) >= 0 {
			return nil, errors.New("answer lost")
		}
		return res, err
	}))
	pb.RegisterTransferServer(l.server, &Receiver{Redis: l.away, Group: func(s string) (string, error) {
		if s == StreamFor(l.app) {
			return "workers", nil
		}
		return "", nil
	}})
	go l.server.Serve(lis)
}

func (l *lab) add(from, n int) {
	pipe := l.home.Pipeline()
	for i := from; i < from+n; i++ {
		pipe.XAdd(context.Background(), &redis.XAddArgs{Stream: l.stream, Values: []any{"n", i, "raw", "\x00\xff"}})
	}
	if _, err := pipe.Exec(context.Background()); err != nil {
		l.t.Fatal(err)
	}
}

// found counts how often every message is stored in both clusters together.
func (l *lab) found() (home, away map[int]int) {
	read := func(r *redis.Client, stream string) map[int]int {
		out := map[int]int{}
		for _, m := range r.XRange(context.Background(), stream, "-", "+").Val() {
			n, err := strconv.Atoi(m.Values["n"].(string))
			if err != nil || m.Values["raw"] != "\x00\xff" {
				l.t.Fatalf("damaged message %v", m)
			}
			out[n]++
		}
		return out
	}
	return read(l.home, l.stream), read(l.away, StreamFor(l.app))
}

func (l *lab) check(total int, twiceAllowed bool) (home, away int) {
	l.t.Helper()
	h, a := l.found()
	for i := range total {
		if n := h[i] + a[i]; n == 0 || n > 1 && !twiceAllowed {
			l.t.Fatalf("message %d is stored %d times", i, n)
		}
	}
	return len(h), len(a)
}

func (l *lab) start() (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.sender.Run(ctx) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			l.t.Fatal(err)
		}
	}
}

func (l *lab) until(what string, ok func() bool) {
	l.t.Helper()
	for range 300 {
		if ok() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	l.t.Fatal("timeout: ", what)
}

func TestMovesEveryMessageOnce(t *testing.T) {
	l := newLab(t)
	l.add(0, 5000)
	first := l.home.XRangeN(context.Background(), l.stream, "-", "+", 1).Val()[0]
	l.sender.SetRate(20000)
	stop := l.start()
	l.until("all moved", func() bool { return l.home.XLen(context.Background(), l.stream).Val() == 0 })
	stop()
	if home, away := l.check(5000, false); home != 0 || away != 5000 {
		t.Fatal(home, away)
	}
	if n := l.home.HGet(context.Background(), ForwardedKey(l.stream), "forwarded").Val(); n != "5000" {
		t.Fatal("counter", n)
	}
	got := l.away.XRangeN(context.Background(), StreamFor(l.app), "-", "+", 1).Val()[0]
	if fmt.Sprint(got.Values[FieldT0]) != fmt.Sprint(enteredAt(first)) {
		t.Fatal("t0", got.Values, first.ID)
	}
	if p := l.home.XPending(context.Background(), l.stream, "workers").Val(); p.Count != 0 {
		t.Fatal("pending", p.Count)
	}
}

func TestKeepsTheRate(t *testing.T) {
	l := newLab(t)
	l.add(0, 20000)
	l.sender.SetRate(1000)
	stop := l.start()
	time.Sleep(3 * time.Second)
	stop()
	if _, away := l.check(20000, false); away < 2500 || away > 3100 {
		t.Fatal("moved in 3 s at 1000/s:", away)
	}
}

func TestLostAnswerDoesNotStoreTwice(t *testing.T) {
	l := newLab(t)
	l.fail.Store(3)
	l.add(0, 2000)
	l.sender.SetRate(20000)
	stop := l.start()
	l.until("all moved", func() bool { return l.home.XLen(context.Background(), l.stream).Val() == 0 })
	stop()
	if _, away := l.check(2000, false); away != 2000 {
		t.Fatal(away)
	}
}

func TestTargetGoesAwayAndComesBack(t *testing.T) {
	l := newLab(t)
	l.add(0, 30000)
	l.sender.SetRate(3000)
	stop := l.start()
	l.until("some moved", func() bool { return l.away.XLen(context.Background(), StreamFor(l.app)).Val() > 2000 })
	l.server.Stop()
	l.until("given back", func() bool { return l.home.XPending(context.Background(), l.stream, "workers").Val().Count == 0 })
	home, away := l.check(30000, true)
	t.Logf("while the target is away: %d at home, %d moved", home, away)
	time.Sleep(time.Second)
	if h, _ := l.check(30000, true); h != home {
		t.Fatal("messages were taken without a target", h, home)
	}
	l.listen(l.addr)
	l.until("moving again", func() bool { return l.away.XLen(context.Background(), StreamFor(l.app)).Val() > int64(away)+2000 })
	stop()
	l.check(30000, true)
}

func TestRecoverAfterACrash(t *testing.T) {
	l, ctx := newLab(t), context.Background()
	l.add(0, 1000)
	first := l.home.XRangeN(ctx, l.stream, "-", "+", 1).Val()[0]
	// Two senders took messages and died before they sent them. A worker is still busy with its own.
	for _, name := range []string{consumerPrefix + ":b", consumerPrefix + ":c", "worker"} {
		if n, err := read(ctx, l.home, l.stream, "workers", name, ">", 100); err != nil || len(n) != 100 {
			t.Fatal(len(n), err)
		}
	}
	Recover(ctx, l.home, l.stream, "workers")
	if home, _ := l.check(1000, false); home != 1000 {
		t.Fatal(home)
	}
	if p := l.home.XPending(ctx, l.stream, "workers").Val(); p.Count != 100 || len(p.Consumers) != 1 {
		t.Fatal("only the worker's messages may be pending", p)
	}
	for _, m := range l.home.XRange(ctx, l.stream, "-", "+").Val() {
		if m.Values["n"] == "0" && enteredAt(m) != enteredAt(first) {
			t.Fatal("lost the time of entry", m)
		}
	}
	l.sender.SetRate(20000)
	stop := l.start()
	l.until("the rest moved", func() bool { return l.home.XLen(ctx, l.stream).Val() == 100 })
	stop()
	l.check(1000, false)
}

// The target reads 1000/s and is asked for 5000/s: about MaxWait of work waits there, the rest stays at home.
// When its workers stop, nothing more comes.
func TestDoesNotFillASlowTarget(t *testing.T) {
	l, ctx := newLab(t), context.Background()
	l.add(0, 30000)
	stream := StreamFor(l.app)
	if err := l.away.XGroupCreateMkStream(ctx, stream, "workers", "0").Err(); err != nil {
		t.Fatal(err)
	}
	var working atomic.Bool
	working.Store(true)
	quit := make(chan struct{})
	defer close(quit)
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-quit:
				return
			case <-tick.C:
				if working.Load() {
					l.away.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "workers", Consumer: "w", Streams: []string{stream, ">"}, Count: 20, Block: -1})
				}
			}
		}
	}()
	unread := func() int64 { return l.away.XInfoGroups(ctx, stream).Val()[0].Lag }
	l.sender.MaxWait = time.Second
	l.sender.SetRate(5000)
	stop := l.start()
	defer stop()
	time.Sleep(3 * time.Second)
	most, least := int64(0), int64(1<<62)
	for range 30 {
		n := unread()
		most, least = max(most, n), min(least, n)
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("waiting in the target: %d to %d", least, most)
	if least < 300 || most > 2000 {
		t.Fatal(least, most)
	}
	working.Store(false)
	time.Sleep(time.Second)
	before := unread()
	time.Sleep(time.Second)
	if after := unread(); after != before {
		t.Fatal("work arrived although nobody reads", before, after)
	}
	working.Store(true)
	l.until("moving again", func() bool { return l.away.XLen(ctx, stream).Val() > 12000 })
}

// Messages that take 30 s each: the estimate needs longer than for fast ones, but works.
func TestWaitOfSlowMessages(t *testing.T) {
	q, now := &queue{stored: 5}, time.Now()
	for s := range 121 {
		q.wait(now.Add(time.Duration(s)*time.Second), int64(4-min(4, s/30)))
	}
	if q.wait(now.Add(2*time.Minute), 0) != 0 {
		t.Fatal("empty queue")
	}
	q.stored += 6
	var wait float64
	for s := 121; s < 200; s++ {
		wait = q.wait(now.Add(time.Duration(s)*time.Second), int64(6-(s-120)/30))
	}
	if wait < 60 || wait > 200 { // four are left, 30 s each
		t.Fatal(wait)
	}
	if len(q.seen) > 10 {
		t.Fatal("remembers too much", len(q.seen))
	}
}

func TestRefusals(t *testing.T) {
	l := newLab(t)
	l.add(0, 10)
	l.sender.SetRate(1000)
	l.sender.App = "ns/unknown"
	stop := l.start()
	time.Sleep(500 * time.Millisecond)
	stop()
	if home, _ := l.check(10, false); home != 10 {
		t.Fatal("moved to a cluster without a Consumer", home)
	}
	l.sender.Stream = StreamFor(l.app)
	if err := l.sender.Run(context.Background()); err == nil {
		t.Fatal("forwarded work from another cluster")
	}
}

func TestZeroRateDropsOldTokens(t *testing.T) {
	l := newLab(t)
	l.sender.SetRate(1000)
	stop := l.start()
	defer stop()
	// Let tokens accumulate on an empty stream, then stop forwarding before new work arrives.
	time.Sleep(300 * time.Millisecond)
	l.sender.SetRate(0)
	time.Sleep(200 * time.Millisecond)
	l.add(0, 50)
	time.Sleep(300 * time.Millisecond)
	if home, away := l.check(50, false); home != 50 || away != 0 {
		t.Fatalf("forwarded while rate was 0: home=%d away=%d", home, away)
	}
}
