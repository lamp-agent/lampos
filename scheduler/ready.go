package scheduler

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/redis/go-redis/v9"
)

const (
	readyBatch    = 128
	readyTTL      = 2 * time.Minute
	readyWindow   = 12 * time.Millisecond
	readyReadWait = 500 * time.Millisecond
)

func (s *Settings) readyDefaults() error {
	if s.ReadyTransport == "" {
		s.ReadyTransport = "dual"
	}
	if s.ReadyShards == 0 {
		s.ReadyShards = 1
	}
	switch s.ReadyTransport {
	case "dual", "streams", "pubsub":
	default:
		return errors.New("scheduler.ready_transport must be dual, streams or pubsub")
	}
	if s.ReadyShards < 1 || s.ReadyShards > 16 {
		return errors.New("scheduler.ready_shards must be between 1 and 16")
	}
	return nil
}

// ReadyBus carries one bit after a committed admission. The consumer can
// only request a normal SQL claim. It cannot select a run, tenant or epoch.
type ReadyBus struct {
	cache  *redis.Client
	legacy bool
	keys   []string
	next   atomic.Uint64
	queue  chan struct{}
}

func NewReadyBus(cache *redis.Client, cfg Settings) (*ReadyBus, error) {
	if cache == nil {
		return nil, errors.New("ready notifications require Valkey")
	}
	if err := cfg.readyDefaults(); err != nil {
		return nil, err
	}
	b := &ReadyBus{cache: cache, legacy: cfg.ReadyTransport != "streams", queue: make(chan struct{}, 1)}
	if cfg.ReadyTransport != "pubsub" {
		// One hash tag keeps a multi-key XREAD in one Valkey slot. All
		// replicas follow all cursors, independent of the replica count.
		for i := range cfg.ReadyShards {
			b.keys = append(b.keys, "lamp:{runs:ready:live}:"+strconv.Itoa(i))
		}
	}
	return b, nil
}

func (b *ReadyBus) Streams() bool { return len(b.keys) > 0 }

// Bound retention and expiry atomically, including when the sender loses its
// connection immediately after the append. No client or model data is stored.
var appendReady = redis.NewScript(`
redis.call('XADD',KEYS[1],'MAXLEN','=',ARGV[1],'*','ready','1')
return redis.call('PEXPIRE',KEYS[1],ARGV[2])`)

func (b *ReadyBus) append(ctx context.Context) error {
	index := (b.next.Add(1) - 1) % uint64(len(b.keys))
	return appendReady.Run(ctx, b.cache, []string{b.keys[index]}, readyBatch, readyTTL.Milliseconds()).Err()
}

// Pulse publishes once per batch, strictly after commit. An old Runtime
// still receives the legacy notification during a rolling deployment.
func (b *ReadyBus) publish(ctx context.Context) error {
	if c, ok := traffic.FromContext(ctx); ok && c.Class != traffic.Live {
		return api.ErrForbidden
	}
	var err error
	if b.legacy {
		err = b.cache.Publish(ctx, ReadyChannel, "1").Err()
	}
	if b.Streams() {
		err = errors.Join(err, b.append(ctx))
	}
	return err
}

func readyHint(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Enqueue is the Runtime's nonblocking path after a successful submission.
// Shadow workers never publish to the live bus.
func (b *ReadyBus) Enqueue(ctx context.Context, owner api.Scope) {
	if c, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID); err == nil && c.Class == traffic.Live && b.Streams() {
		readyHint(b.queue)
	}
}

func coalesceReady(ctx context.Context, ch chan struct{}, send func()) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
		}
		// The window is fixed even under continuous arrivals.
		select {
		case <-ctx.Done():
			return
		case <-time.After(readyWindow):
		}
		select {
		case <-ch:
		default:
		}
		send()
	}
}

// Run joins every reader before returning. wake must be local-only to avoid
// rebroadcast loops. The SQL polling loop remains independent of this bus.
func (b *ReadyBus) Run(ctx context.Context, wake func(), load func() (int, int)) {
	if c, ok := traffic.FromContext(ctx); ok && c.Class != traffic.Live {
		return
	}
	signals := make(chan struct{}, 1)
	var wg sync.WaitGroup
	defer wg.Wait()
	if b.legacy {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sub := b.cache.Subscribe(ctx, ReadyChannel)
			defer sub.Close()
			messages := sub.Channel()
			for {
				select {
				case <-ctx.Done():
					return
				case msg, ok := <-messages:
					if !ok {
						return
					}
					if msg.Payload == "1" {
						readyHint(signals)
					}
				}
			}
		}()
	}
	if b.Streams() {
		wg.Add(2)
		go func() { defer wg.Done(); b.read(ctx, signals) }()
		go func() {
			defer wg.Done()
			coalesceReady(ctx, b.queue, func() {
				// Idle replicas handle their own traffic. Ask peers to
				// help only when all local executors are occupied.
				if active, capacity := load(); active < capacity {
					return
				}
				call, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
				if err := b.append(call); err != nil {
					telemetry.RecordCacheDegraded(ctx, "write")
				}
			})
		}()
	}
	coalesceReady(ctx, signals, wake)
}

func (b *ReadyBus) read(ctx context.Context, signals chan struct{}) {
	// Isolate the blocking read from heartbeat, admission and quota pools.
	options := *b.cache.Options()
	// go-redis binds these objects to the original client's connection pool.
	options.PushNotificationProcessor, options.MaintNotificationsConfig = nil, nil
	options.PoolSize, options.MaxActiveConns, options.MinIdleConns = 1, 1, 0
	options.MaxRetries, options.DialerRetries, options.ContextTimeoutEnabled = -1, 1, true
	options.DialTimeout = 250 * time.Millisecond
	reader := redis.NewClient(&options)
	defer reader.Close()
	positions := make(map[string]int, len(b.keys))
	streams := append([]string(nil), b.keys...)
	for _, key := range b.keys {
		positions[key] = len(streams)
		streams = append(streams, "0-0")
	}
	const retry = 50 * time.Millisecond
	backoff := retry
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, 2*readyReadWait)
		rows, err := reader.XRead(call, &redis.XReadArgs{Streams: streams, Count: readyBatch, Block: readyReadWait}).Result()
		cancel()
		if err != nil && !errors.Is(err, redis.Nil) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				backoff = min(backoff*2, time.Second)
				continue
			}
		}
		backoff = retry
		for _, stream := range rows {
			pos, ok := positions[stream.Stream]
			if !ok {
				continue
			}
			for _, entry := range stream.Messages {
				// Retain the cursor across reconnects, even for unknown
				// versions. Any gap is harmless because SQL is polled.
				streams[pos] = entry.ID
				if len(entry.Values) == 1 && entry.Values["ready"] == "1" {
					readyHint(signals)
				}
			}
		}
	}
}
