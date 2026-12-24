package transfer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
)

// StreamPrefix starts the names of streams that hold work from other clusters. Such work is never
// forwarded again, so a message moves at most once.
const StreamPrefix = "constellation:"

// StreamFor is the stream in the target cluster for an application (namespace/name of its Consumer).
func StreamFor(app string) string { return StreamPrefix + app }

// FieldT0 is added to every forwarded message: when it first entered a queue, Unix milliseconds. The
// entry ID in the target cluster only tells when it arrived there.
const FieldT0 = "t0"

// batchMemory is how long the receiver recognises a batch that is sent again.
const batchMemory = time.Hour

// store writes a batch once. The marker comes last: if a write fails halfway, the batch is sent again and
// some messages arrive twice, but none is lost. KEYS: stream, batch marker. ARGV: marker lifetime in ms, number of
// messages, then per message the number of arguments and the field names and values.
var store = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
local at = 3
for _ = 1, tonumber(ARGV[2]) do
  local n = tonumber(ARGV[at])
  redis.call('XADD', KEYS[1], '*', unpack(ARGV, at + 1, at + n))
  at = at + n + 1
end
redis.call('SET', KEYS[2], 1, 'PX', ARGV[1])
return 1`)

// Receiver stores work from other clusters in this cluster's Redis.
type Receiver struct {
	pb.UnimplementedTransferServer
	Redis *redis.Client
	// Group returns the consumer group that reads the stream in this cluster, "" if there is none. Without
	// one the work would wait forever.
	Group func(stream string) (string, error)

	mu     sync.Mutex
	queues map[string]*queue // by stream
}

func (r *Receiver) Deliver(ctx context.Context, b *pb.Batch) (*pb.Receipt, error) {
	stream := StreamFor(b.App)
	group, err := r.Group(stream)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if b.App == "" || group == "" {
		return nil, status.Errorf(codes.NotFound, "no Consumer reads %s here", stream)
	}
	if len(b.Messages) == 0 {
		wait, err := r.wait(ctx, stream, group, 0)
		if err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		return &pb.Receipt{WaitSeconds: wait}, nil
	}
	if b.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "batch without id")
	}
	args := []any{batchMemory.Milliseconds(), len(b.Messages)}
	for _, m := range b.Messages {
		args = append(args, 2*len(m.Fields)+2)
		for _, f := range m.Fields {
			args = append(args, f.Name, f.Value)
		}
		args = append(args, FieldT0, m.T0Ms)
	}
	stored, err := store.Run(ctx, r.Redis, []string{stream, stream + ":batch:" + b.Id}, args...).Int()
	if err != nil {
		return nil, status.Error(codes.Unavailable, fmt.Sprintf("store batch: %v", err))
	}
	if stored == 0 {
		log.Printf("%s: batch %s was stored before", stream, b.Id)
	}
	// The batch is safe now, so an error here must not look like a failed delivery.
	wait, err := r.wait(ctx, stream, group, stored*len(b.Messages))
	if err != nil {
		log.Printf("%s: %v", stream, err)
	}
	return &pb.Receipt{WaitSeconds: wait}, nil
}

// Left returns how many messages of a stream nobody has read yet, and how many are being processed.
func Left(ctx context.Context, r *redis.Client, stream, group string) (unread, pending int64, err error) {
	pipe := r.Pipeline()
	length, groups := pipe.XLen(ctx, stream), pipe.XInfoGroups(ctx, stream)
	_, err = pipe.Exec(ctx)
	if length.Err() != nil {
		return 0, 0, length.Err()
	}
	if unread = length.Val(); err != nil {
		if unread == 0 {
			err = nil // the stream does not exist
		}
		return unread, 0, err
	}
	for _, g := range groups.Val() {
		if g.Name == group {
			if unread, pending = g.Lag, g.Pending; unread < 0 {
				// Redis does not know it for a moment when messages are deleted.
				unread = max(0, length.Val()-g.Pending)
			}
		}
	}
	return unread, pending, nil
}

// wait counts the messages that were just stored and estimates how long the next one waits.
func (r *Receiver) wait(ctx context.Context, stream, group string, stored int) (float64, error) {
	unread, _, err := Left(ctx, r.Redis, stream, group)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.queues == nil {
		r.queues = map[string]*queue{}
	}
	q := r.queues[stream]
	if q == nil {
		q = &queue{}
		r.queues[stream] = q
	}
	q.stored += int64(stored)
	if err != nil {
		return 0, err
	}
	return q.wait(time.Now(), unread), nil
}

const (
	// The rate at which workers read is measured over at least this time and this many messages, so that it
	// also works for messages that take minutes.
	readTime  = 2 * time.Second
	readCount = 20
	// firstLook is the shortest time that says anything about the rate.
	firstLook = 300 * time.Millisecond
)

// queue remembers how many messages of a stream were read at which time.
type queue struct {
	stored int64 // since the agent started
	seen   []look
}

type look struct {
	at   time.Time
	read int64
}

// wait estimates in seconds how long a message waits that comes after the unread ones.
func (q *queue) wait(now time.Time, unread int64) float64 {
	l := look{now, q.stored - unread}
	if unread == 0 {
		q.seen = append(q.seen[:0], l)
		return 0
	}
	if n := len(q.seen); n > 1 && q.seen[n-1].read == l.read && q.seen[n-2].read == l.read {
		q.seen[n-1] = l
	} else {
		q.seen = append(q.seen, l)
	}
	for len(q.seen) > 2 && now.Sub(q.seen[1].at) >= readTime && l.read-q.seen[1].read >= readCount {
		q.seen = q.seen[1:]
	}
	took := now.Sub(q.seen[0].at)
	if took < firstLook {
		return 0
	}
	return float64(unread) * took.Seconds() / float64(max(1, l.read-q.seen[0].read))
}
