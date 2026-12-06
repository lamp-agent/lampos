package harness

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type testCache struct {
	mu sync.Mutex
	w Window
	hit bool
	ttl time.Duration
}

func (c *testCache) Lookup(context.Context, WindowKey) (Window, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneWindow(c.w), c.hit, nil
}

func (c *testCache) PublishIfNewer(_ context.Context, _ WindowKey, w Window, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.w = w
	c.hit = true
	c.ttl = ttl
	return nil
}

type testCold struct {
	calls atomic.Int32
	started, release chan struct{}
}

func (c *testCold) Read(ctx context.Context, _ WindowKey) (Window, error) {
	if c.calls.Add(1) == 1 {
		close(c.started)
	}
	select {
	case <-ctx.Done():
		return Window{}, ctx.Err()
	case <-c.release:
		return Window{Head: 9, Summary: &SessionEvent{Seq: 8}, Events: []SessionEvent{{Seq: 9}}}, nil
	}
}

func TestSingleflightRecall(t *testing.T) {
	cache := &testCache{}
	cold := &testCold{started: make(chan struct{}), release: make(chan struct{})}
	service, err := NewRecallService(cache, cold, time.Minute, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	key := WindowKey{api.Scope{TenantID: "t", UserID: "u"}, "s"}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, e := service.Recall(ctx, key)
		done <-e
	}()
	<-cold.started
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatal(err)
	}
	results := make(chan Window, 8)
	for i := 0; i < 8; i++ {
		go func() {
			w, err := service.Recall(context.Background(), key)
			if err != nil {
				t.Error(err)
			}
			results <-w
		}()
	}
	close(cold.release)
	for i := 0; i < 8; i++ {
		w := <-results
		if w.Summary == nil || w.Summary.Seq != 8 || len(w.Events) != 1 || w.Events[0].Seq != 9 {
			t.Fatal(w)
		}
		w.Events[0].Seq = 0
	}
	if cold.calls.Load() != 1 || cache.ttl != time.Minute {
		t.Fatal(cold.calls.Load(), cache.ttl)
	}
}
