package connectors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/gateway/speculative"
	"github.com/lamp-agent/lampos/providers/search"
	"github.com/redis/go-redis/v9"
)

type webSearchCache struct {
	namespace string
	client    *redis.Client
	mu        sync.Mutex
	local     map[string]searchCacheEntry
	flights   map[string]*searchFlight
}
type searchFlight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	payload string
	err     error
}
type searchCacheEntry struct {
	payload string
	expires time.Time
}

func searchHash(v any) string {
	bytes, _ := json.Marshal(v)
	digest := sha256.Sum256(bytes)
	return hex.EncodeToString(digest[:])
}
func newWebSearchCache(routes []search.Endpoint, client *redis.Client) *webSearchCache {
	return &webSearchCache{namespace: searchHash(routes), client: client, local: make(map[string]searchCacheEntry), flights: make(map[string]*searchFlight)}
}
func (c *webSearchCache) get(ctx context.Context, key string) (string, bool) {
	c.mu.Lock()
	e, ok := c.local[key]
	if ok && !time.Now().Before(e.expires) {
		delete(c.local, key)
		ok = false
	}
	c.mu.Unlock()
	if ok {
		return e.payload, true
	}
	if c.client != nil {
		lookup, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		s, err := c.client.Get(lookup, key).Result()
		if err == nil && len(s) <= 128<<10 && json.Valid([]byte(s)) {
			return s, true
		}
	}
	return "", false
}
func (c *webSearchCache) put(ctx context.Context, key, value string, ttl time.Duration) {
	if c.client != nil {
		// A second copy local to every replica cannot be swept centrally.
		write, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		speculative.CacheOwnerValue(write, c.client, key, value, ttl, false)
		return
	}
	c.mu.Lock()
	now := time.Now()
	if len(c.local) >= 256 {
		var oldest string
		var expiry time.Time
		for k, v := range c.local {
			if !now.Before(v.expires) {
				delete(c.local, k)
				continue
			}
			if oldest == "" || v.expires.Before(expiry) {
				oldest, expiry = k, v.expires
			}
		}
		if len(c.local) >= 256 {
			delete(c.local, oldest)
		}
	}
	c.local[key] = searchCacheEntry{value, now.Add(ttl)}
	c.mu.Unlock()
}
func (w *WebTools) searchWeb(ctx context.Context, owner api.Scope, q search.Request) (json.RawMessage, error) {
	c := w.resultCache
	key := ownerkeys.WebSearch(owner, searchHash([]any{c.namespace, q}))
	c.mu.Lock()
	f := c.flights[key]
	if f == nil {
		shared, cancel := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
		f = &searchFlight{done: make(chan struct{}), cancel: cancel}
		c.flights[key] = f
		go func() {
			defer cancel()
			f.payload, f.err = w.loadSearch(shared, key, q)
			c.mu.Lock()
			if c.flights[key] == f {
				delete(c.flights, key)
			}
			close(f.done)
			c.mu.Unlock()
		}()
	}
	f.waiters++
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		c.mu.Lock()
		f.waiters--
		if f.waiters == 0 && c.flights[key] == f {
			delete(c.flights, key)
			f.cancel()
		}
		c.mu.Unlock()
		return nil, ctx.Err()
	case <-f.done:
		return json.RawMessage(f.payload), f.err
	}
}

func (w *WebTools) loadSearch(ctx context.Context, key string, q search.Request) (string, error) {
	c := w.resultCache
	if value, ok := c.get(ctx, key); ok {
		return value, nil
	}
	payload, err := w.querySearch(ctx, q)
	if err != nil {
		return "", err
	}
	ttl := 10 * time.Minute
	if q.TimeRange == "day" || q.Topic == "news" {
		ttl = 2 * time.Minute
	}
	c.put(ctx, key, string(payload), ttl)
	return string(payload), nil
}

func (w *WebTools) querySearch(ctx context.Context, q search.Request) (json.RawMessage, error) {
	rows, err := w.search.SearchFiltered(ctx, q, func(r search.Result) (search.Result, bool) {
		u, err := PublicWebURL(r.URL)
		if err != nil {
			return search.Result{}, false
		}
		r.URL, r.Domain = u.String(), u.Hostname()
		r.Title, _ = webText([]byte(r.Title), true, 256)
		r.Snippet, _ = webText([]byte(r.Snippet), true, 1024)
		return r, true
	})
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []search.Result{}
	}
	return json.Marshal(struct {
		Results []search.Result `json:"results"`
	}{rows})
}
