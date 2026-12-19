package agenteval

import (
	"context"
	"errors"
	"fmt"
	"golang.org/x/sync/errgroup"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/redis/go-redis/v9"
)

type evalColdReads struct {
	store.Repository
	reads atomic.Int64
}

func (r *evalColdReads) Recall(ctx context.Context, o api.Scope, id string) (harness.Window, error) {
	r.reads.Add(1)
	return r.Repository.Recall(ctx, o, id)
}

// A trial uses only its fresh PRIMARY_DOT. Record the actual key produced by
// the cache layer without duplicating the production owner-scoping algorithm.
type evalWindowCache struct {
	store.WindowCache
	mu  sync.Mutex
	key string
}

func (c *evalWindowCache) Store(ctx context.Context, key string, w harness.Window, ttl time.Duration) error {
	c.mu.Lock()
	if c.key != "" && c.key != key {
		c.mu.Unlock()
		return errors.New("multiple cache scopes in single-session episode")
	}
	c.key = key
	c.mu.Unlock()
	return c.WindowCache.Store(ctx, key, w, ttl)
}
func (c *evalWindowCache) scopeKey() string { c.mu.Lock(); defer c.mu.Unlock(); return c.key }

// This disposable one-key cache is confined to an offline trial. Cached.Recall
// and the canonical repository are the same code paths used with Valkey.
type localEvalWindow struct {
	mu    sync.Mutex
	key   string
	data  harness.Window
	until time.Time
}

func (m *localEvalWindow) Load(ctx context.Context, key string, head uint64, refresh time.Duration) (harness.Window, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return harness.Window{}, false, err
	}
	if m.key != key || !time.Now().Before(m.until) || m.data.Head != head {
		return harness.Window{}, false, nil
	}
	if refresh > 0 {
		m.until = time.Now().Add(refresh)
	}
	return m.data, true, nil
}
func (m *localEvalWindow) Store(ctx context.Context, key string, w harness.Window, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if ttl <= 0 {
		return api.ErrInvalid
	}
	if m.key != key || !time.Now().Before(m.until) || w.Head >= m.data.Head {
		m.key, m.data, m.until = key, w, time.Now().Add(ttl)
	}
	return nil
}

type EvalWindowProbe struct {
	Cached *store.Cached
	cold   *evalColdReads
	cache  *evalWindowCache
	valkey redis.UniversalClient
	local  *localEvalWindow
	Name   string
}

func NewEvalWindow(repo store.Repository, valkey redis.UniversalClient) (*EvalWindowProbe, error) {
	p := &EvalWindowProbe{cold: &evalColdReads{Repository: repo}, cache: &evalWindowCache{}, valkey: valkey}
	if valkey != nil {
		p.Name = "valkey"
		p.cache.WindowCache = store.NewRedisCache(valkey)
	} else {
		p.Name = "memory_ttl_fixture"
		p.local = &localEvalWindow{}
		p.cache.WindowCache = p.local
	}
	var err error
	p.Cached, err = store.NewCached(p.cold, p.cache, store.CacheOptions{TTL: time.Minute})
	return p, err
}

func (p *EvalWindowProbe) Expire(ctx context.Context) error {
	key := p.cache.scopeKey()
	if key == "" {
		return errors.New("trial did not populate its hot window")
	}
	if p.valkey == nil {
		p.local.mu.Lock()
		defer p.local.mu.Unlock()
		if p.local.key != key || !time.Now().Before(p.local.until) {
			return errors.New("fixture window was already cold")
		}
		p.local.until = time.Now()
		return nil
	}
	applied, err := p.valkey.PExpire(ctx, key, time.Millisecond).Result()
	if err != nil {
		return fmt.Errorf("set eval window expiry: %w", err)
	}
	if !applied {
		return errors.New("Valkey window was already cold")
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		exists, err := p.valkey.Exists(ctx, key).Result()
		if err != nil {
			return fmt.Errorf("check eval window expiry: %w", err)
		}
		if exists == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (p *EvalWindowProbe) Probe(ctx context.Context, owner api.Scope, id string, readers int) (harness.Window, int64, bool, error) {
	before := p.cold.reads.Load()
	windows := make([]harness.Window, readers)
	group, gctx := errgroup.WithContext(ctx)
	start := make(chan struct{})
	for i := range readers {
		group.Go(func() error {
			select {
			case <-gctx.Done():
				return gctx.Err()
			case <-start:
			}
			var err error
			windows[i], err = p.Cached.Recall(gctx, owner, id)
			return err
		})
	}
	close(start)
	if err := group.Wait(); err != nil {
		return harness.Window{}, 0, false, err
	}
	w := windows[0]
	for _, other := range windows[1:] {
		if other.Head != w.Head {
			return harness.Window{}, 0, false, errors.New("cold readers returned different heads")
		}
	}
	key := p.cache.scopeKey()
	_, hit, err := p.cache.Load(ctx, key, w.Head, 0)
	if err != nil {
		return harness.Window{}, 0, false, err
	}
	if hit && p.valkey != nil {
		ttl, err := p.valkey.PTTL(ctx, key).Result()
		if err != nil {
			return harness.Window{}, 0, false, err
		}
		hit = ttl > 0
	}
	return w, p.cold.reads.Load() - before, hit, nil
}
