package gateway

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/redis/go-redis/v9"
)

const runWatermarkChannel = "lamp:runs:journal:live:v1"

// A single subscription serves all local streams. Each reader has room for
// one pending wakeup, regardless of how far behind its journal cursor is.
type runWatermarks struct {
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	queue   chan store.RunWatermark
	mu      sync.Mutex
	watches map[string]map[chan struct{}]struct{}
}

func newRunWatermarks(cache *redis.Client, roles Roles) *runWatermarks {
	if cache == nil {
		if roles.Harness && roles.Gateway {
			return &runWatermarks{watches: make(map[string]map[chan struct{}]struct{})}
		}
		return nil
	}
	if !roles.Harness && !roles.Gateway {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &runWatermarks{cancel: cancel}
	if roles.Harness {
		b.queue = make(chan store.RunWatermark, 256)
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			b.publish(ctx, cache)
		}()
	}
	if roles.Gateway {
		b.watches = make(map[string]map[chan struct{}]struct{})
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			b.subscribe(ctx, cache)
		}()
	}
	return b
}

func (b *runWatermarks) close() {
	if b != nil && b.cancel != nil {
		b.cancel()
		b.wg.Wait()
	}
}

// Never make the worker wait for Valkey after a successful SQL commit.
func (b *runWatermarks) enqueue(mark store.RunWatermark) {
	if b == nil {
		return
	}
	if b.queue != nil {
		select {
		case b.queue <- mark:
		default: // A missed hint is covered by the journal poll.
		}
	} else if mark.SessionID != "" && mark.RunID != "" && mark.Seq > 0 {
		b.mu.Lock()
		wakeJournalReaders(b.watches[mark.SessionID])
		b.mu.Unlock()
	}
}

func (b *runWatermarks) publish(ctx context.Context, cache *redis.Client) {
	for {
		select {
		case <-ctx.Done():
			return
		case mark := <-b.queue:
			// Pipeline only what is already queued. Never delay the first token.
			send, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			pipe := cache.Pipeline()
			for i := 0; ; i++ {
				payload, _ := json.Marshal(mark)
				pipe.Publish(send, runWatermarkChannel, payload)
				if i == 63 || len(b.queue) == 0 {
					break
				}
				mark = <-b.queue
			}
			_, _ = pipe.Exec(send)
			cancel()
		}
	}
}

func (b *runWatermarks) subscribe(ctx context.Context, cache *redis.Client) {
	sub := cache.Subscribe(ctx, runWatermarkChannel)
	defer sub.Close()
	messages := sub.ChannelWithSubscriptions()
	for {
		select {
		case <-ctx.Done():
			return
		case item, ok := <-messages:
			if !ok {
				return
			}
			switch msg := item.(type) {
			case *redis.Subscription:
				// Cover commits between the initial read and subscription ACK,
				// including the gap during an automatic resubscribe.
				b.mu.Lock()
				for _, readers := range b.watches {
					wakeJournalReaders(readers)
				}
				b.mu.Unlock()
			case *redis.Message:
				var mark store.RunWatermark
				if len(msg.Payload) > 256 || json.Unmarshal([]byte(msg.Payload), &mark) != nil || mark.SessionID == "" || mark.RunID == "" || mark.Seq == 0 {
					continue
				}
				b.mu.Lock()
				wakeJournalReaders(b.watches[mark.SessionID])
				b.mu.Unlock()
			}
		}
	}
}

func wakeJournalReaders(readers map[chan struct{}]struct{}) {
	for ch := range readers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (b *runWatermarks) watch(session string) (<-chan struct{}, func()) {
	if b == nil || b.watches == nil {
		return nil, func() {}
	}
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	if b.watches[session] == nil {
		b.watches[session] = make(map[chan struct{}]struct{})
	}
	b.watches[session][ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.watches[session], ch)
		if len(b.watches[session]) == 0 {
			delete(b.watches, session)
		}
	}
}
