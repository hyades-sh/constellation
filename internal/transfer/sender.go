// Package transfer moves queue messages to another cluster. The sender runs beside the application's
// consumers: it joins their consumer group and takes only its share, so without it, or when it fails,
// the application works as before. A message leaves the home queue only after the target cluster has
// stored it. Delivery is at least once: after a crash or an unclear answer it can be processed twice.
package transfer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
)

const (
	// consumerPrefix starts the consumer names of the senders in the application's group.
	consumerPrefix = "constellation-router"
	maxBatch       = 500                    // messages per call
	pause          = 50 * time.Millisecond  // between two looks at the rate; keeps the calls to Redis few
	callTimeout    = 2 * time.Second        // one attempt
	giveUp         = 5 * time.Second        // then the messages go back to the home queue
	probeEvery     = 2 * time.Second        // while the target is not available
	readBlock      = 100 * time.Millisecond // wait for messages
)

// fieldReturned marks a message that went back to the home queue, with the time it first entered.
const fieldReturned = "constellation-returned"

// ForwardedKey is a hash next to the home stream; its field "forwarded" counts the messages that left.
func ForwardedKey(stream string) string { return stream + ":constellation" }

// confirm removes messages that are stored in the target cluster and counts them. KEYS: stream,
// counter hash. ARGV: group, IDs.
var confirm = redis.NewScript(`
local n = redis.call('XACK', KEYS[1], ARGV[1], unpack(ARGV, 2))
redis.call('XDEL', KEYS[1], unpack(ARGV, 2))
redis.call('HINCRBY', KEYS[2], 'forwarded', n)
return n`)

// giveBack appends a copy for the application's own consumers and removes the original. Messages that
// somebody else acknowledged in the meantime are not copied. KEYS: stream. ARGV: group, then per
// message its ID, the number of field arguments and the fields.
var giveBack = redis.NewScript(`
local n, at = 0, 2
while at <= #ARGV do
  local id, fields = ARGV[at], tonumber(ARGV[at + 1])
  if redis.call('XACK', KEYS[1], ARGV[1], id) == 1 then
    redis.call('XADD', KEYS[1], '*', unpack(ARGV, at + 2, at + 1 + fields))
    n = n + 1
  end
  redis.call('XDEL', KEYS[1], id)
  at = at + 2 + fields
end
return n`)

// Sender forwards messages of one application to one target cluster.
type Sender struct {
	Redis         *redis.Client
	Stream, Group string
	App           string // namespace/name of the Consumer
	Target        string // address of the target; a group has at most one sender for each
	Client        pb.TransferClient
	MaxWait       time.Duration // no more leaves while messages wait longer than this in the target

	rate atomic.Uint64 // messages/s, as float bits
	wait float64       // seconds that messages wait in the target, from its last answer
}

// SetRate changes how many messages per second leave; 0 stops forwarding.
func (s *Sender) SetRate(perSecond float64) { s.rate.Store(math.Float64bits(max(perSecond, 0))) }

// Run forwards until ctx ends. Messages in flight at that moment stay pending until Recover.
func (s *Sender) Run(ctx context.Context) error {
	if strings.HasPrefix(s.Stream, StreamPrefix) {
		return fmt.Errorf("%s holds work from another cluster, which is not forwarded again", s.Stream)
	}
	s.waitForTarget(ctx)
	var tokens float64
	last := time.Now()
	for ctx.Err() == nil {
		sleep(ctx, pause)
		rate := math.Float64frombits(s.rate.Load())
		now := time.Now()
		if rate <= 0 {
			tokens, last = 0, now
			continue
		}
		tokens = min(tokens+now.Sub(last).Seconds()*rate, maxBatch)
		last = now
		if tokens < 1 {
			continue
		}
		n := int64(tokens)
		msgs, err := read(ctx, s.Redis, s.Stream, s.Group, consumerPrefix+":"+s.Target, ">", n)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("%s: %v", s.App, err)
				sleep(ctx, probeEvery)
			}
			continue
		}
		tokens -= float64(len(msgs))
		if int64(len(msgs)) < n {
			tokens = min(tokens, 1)
		}
		if len(msgs) > 0 && !s.forward(ctx, msgs) {
			tokens, last = 0, time.Now()
		}
		if s.wait > s.MaxWait.Seconds() {
			s.hold(ctx)
			tokens, last = min(tokens, 1), time.Now()
		}
	}
	return nil
}

func read(ctx context.Context, r *redis.Client, stream, group, consumer, from string, n int64) ([]redis.XMessage, error) {
	res, err := r.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: consumer,
		Streams: []string{stream, from}, Count: n, Block: readBlock}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", stream, err)
	}
	if len(res) == 0 {
		return nil, nil
	}
	return res[0].Messages, nil
}

// Recover returns to the home queue what the senders of an earlier agent took and did not finish. Call it
// before the first Run. The target may have stored some of it already: that is processed twice.
func Recover(ctx context.Context, r *redis.Client, stream, group string) {
	untilDone(ctx, "recover "+stream, func() error {
		consumers, err := r.XInfoConsumers(ctx, stream, group).Result()
		if err != nil {
			return err
		}
		for _, c := range consumers {
			if !strings.HasPrefix(c.Name, consumerPrefix) {
				continue
			}
			for {
				msgs, err := read(ctx, r, stream, group, c.Name, "0", maxBatch)
				if err != nil {
					return err
				}
				if len(msgs) == 0 {
					break
				}
				if err := returnHome(ctx, r, stream, group, msgs); err != nil {
					return err
				}
				log.Printf("%s: %d unfinished messages went back to the queue", stream, len(msgs))
			}
		}
		return nil
	})
}

// returnHome runs giveBack for these messages.
func returnHome(ctx context.Context, r *redis.Client, stream, group string, msgs []redis.XMessage) error {
	args := []any{group}
	for _, m := range msgs {
		if len(m.Values) == 0 {
			// Deleted while it was pending: only the acknowledgment is missing.
			if err := r.XAck(ctx, stream, group, m.ID).Err(); err != nil {
				return err
			}
			continue
		}
		args = append(args, m.ID, 2*len(m.Values)+2)
		if _, before := m.Values[fieldReturned]; before {
			args[len(args)-1] = 2 * len(m.Values)
		}
		for name, v := range m.Values {
			if name != fieldReturned {
				args = append(args, name, v)
			}
		}
		args = append(args, fieldReturned, enteredAt(m))
	}
	return giveBack.Run(ctx, r, []string{stream}, args...).Err()
}

// forward delivers a batch or gives it back. It reports whether the target took it.
func (s *Sender) forward(ctx context.Context, msgs []redis.XMessage) bool {
	batch := &pb.Batch{App: s.App, Id: newID()}
	ids := []any{s.Group}
	for _, m := range msgs {
		ids = append(ids, m.ID)
		if len(m.Values) == 0 {
			continue // deleted while it was pending: nothing to move
		}
		out := &pb.Message{T0Ms: enteredAt(m)}
		for name, v := range m.Values {
			if name != fieldReturned {
				out.Fields = append(out.Fields, &pb.Field{Name: []byte(name), Value: []byte(fmt.Sprint(v))})
			}
		}
		batch.Messages = append(batch.Messages, out)
	}
	var err error
	for start := time.Now(); ; sleep(ctx, 200*time.Millisecond) {
		if len(batch.Messages) > 0 {
			err = s.deliver(ctx, batch)
		}
		if err == nil || ctx.Err() != nil || time.Since(start) > giveUp {
			break
		}
	}
	if ctx.Err() != nil {
		return false
	}
	if err == nil {
		untilDone(ctx, s.App+": confirm", func() error {
			return confirm.Run(ctx, s.Redis, []string{s.Stream, ForwardedKey(s.Stream)}, ids...).Err()
		})
		return true
	}
	log.Printf("%s: target unavailable, %d messages go back to the home queue: %v", s.App, len(msgs), err)
	untilDone(ctx, s.App+": give back", func() error { return returnHome(ctx, s.Redis, s.Stream, s.Group, msgs) })
	s.waitForTarget(ctx)
	return false
}

// hold returns when the target has caught up. Its workers never run dry: MaxWait of work is left. What waits
// at home instead can still be done there.
func (s *Sender) hold(ctx context.Context) {
	for ctx.Err() == nil && s.wait > s.MaxWait.Seconds() {
		sleep(ctx, readBlock)
		if err := s.deliver(ctx, &pb.Batch{App: s.App}); err != nil {
			s.wait = 0
			s.waitForTarget(ctx)
		}
	}
}

// waitForTarget returns when the target answers. No message is taken before that.
func (s *Sender) waitForTarget(ctx context.Context) {
	last := ""
	for ctx.Err() == nil {
		err := s.deliver(ctx, &pb.Batch{App: s.App})
		if err == nil {
			log.Printf("%s: target ready", s.App)
			return
		}
		if text := err.Error(); text != last && ctx.Err() == nil {
			last = text
			log.Printf("%s: waiting for the target: %v", s.App, err)
		}
		sleep(ctx, probeEvery)
	}
}

func (s *Sender) deliver(ctx context.Context, b *pb.Batch) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	receipt, err := s.Client.Deliver(ctx, b)
	if err == nil {
		s.wait = receipt.WaitSeconds
	}
	return err
}

// untilDone repeats a step on the home queue: leaving it out would send or process messages twice.
func untilDone(ctx context.Context, what string, step func() error) {
	last := ""
	for ctx.Err() == nil {
		err := step()
		if err == nil {
			return
		}
		if text := err.Error(); text != last {
			last = text
			log.Printf("%s: %v", what, err)
		}
		sleep(ctx, 500*time.Millisecond)
	}
}

// enteredAt is when a message first entered the home queue, Unix milliseconds.
func enteredAt(m redis.XMessage) int64 {
	raw, ok := m.Values[fieldReturned].(string)
	if !ok {
		raw, _, _ = strings.Cut(m.ID, "-")
	}
	ms, _ := strconv.ParseInt(raw, 10, 64)
	return ms
}

func newID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
