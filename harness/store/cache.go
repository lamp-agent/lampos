package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

const DefaultCacheTTL = 24 * time.Hour
const cacheProbeTimeout = 150 * time.Millisecond

var ErrFallbackLimited = fault.Limit(time.Second, errors.New("session cache fallback capacity exhausted"))
var errCorruptProjection = fault.New(fault.TransientUpstream, errors.New("unreadable cached session window"))

type CacheOptions struct {
	TTL             time.Duration
	RefreshTTLOnHit bool
	// Per-repository protection for full SQL snapshots during a cache outage.
	// Healthy misses and authorized head reads never spend this allowance.
	FallbackPerSecond   int
	FallbackConcurrency int
}

// WindowCache is a disposable, owner-scoped projection. Only authoritative heads can be returned.
type WindowCache interface {
	Load(ctx context.Context, key string, head uint64, refresh time.Duration) (harness.Window, bool, error)
	Store(ctx context.Context, key string, window harness.Window, ttl time.Duration) error
}

type Cached struct {
	Repository
	cache                       WindowCache
	options                     CacheOptions
	loads                       singleflight.Group
	liveFallback, drillFallback fallbackBudget
}

type fallbackBudget struct {
	mu         sync.Mutex
	lastRefill time.Time
	tokens     float64
	inFlight   int
}

func NewCached(repo Repository, cache WindowCache, options CacheOptions) (*Cached, error) {
	if options.TTL == 0 {
		options.TTL = DefaultCacheTTL
	}
	if options.FallbackPerSecond == 0 {
		options.FallbackPerSecond = 64
	}
	if options.FallbackConcurrency == 0 {
		options.FallbackConcurrency = 8
	}
	if repo == nil || cache == nil || options.TTL < time.Millisecond || options.FallbackPerSecond < 1 || options.FallbackConcurrency < 1 {
		return nil, fmt.Errorf("%w: cache, backend or TTL", api.ErrInvalid)
	}
	initial := func() fallbackBudget {
		return fallbackBudget{lastRefill: time.Now(), tokens: float64(options.FallbackConcurrency)}
	}
	return &Cached{Repository: repo, cache: cache, options: options, liveFallback: initial(), drillFallback: initial()}, nil
}

// Take one token per independent snapshot, after singleflight coalescing.
// The concurrency limit also bounds slow queries when the bucket refills.
func (c *fallbackBudget) admit(options CacheOptions) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.tokens = min(float64(options.FallbackConcurrency), c.tokens+now.Sub(c.lastRefill).Seconds()*float64(options.FallbackPerSecond))
	c.lastRefill = now
	if c.tokens < 1 || c.inFlight >= options.FallbackConcurrency {
		return false
	}
	c.tokens--
	c.inFlight++
	return true
}

func (c *fallbackBudget) finish() {
	c.mu.Lock()
	c.inFlight--
	c.mu.Unlock()
}

func (c *Cached) storeWindow(ctx context.Context, key string, w harness.Window) {
	probe, cancel := context.WithTimeout(ctx, cacheProbeTimeout)
	defer cancel()
	if err := c.cache.Store(probe, key, w, c.options.TTL); err != nil {
		telemetry.RecordCacheDegraded(ctx, "write")
	}
}

func cacheKey(owner api.Scope, id string) string {
	return ownerkeys.Window(owner, id)
}

// Each revision gets a different TTL-bounded key, including when a rewind
// keeps the physical head unchanged. An in-flight old fill can only touch its own revision.
func windowKey(s harness.Session) string {
	key := cacheKey(s.Owner, s.ID)
	if s.LineageRevision != 0 {
		return fmt.Sprintf("%s:r%d", key, s.LineageRevision)
	}
	return key
}

func copyWindow(w harness.Window) harness.Window {
	if w.Summary != nil {
		s := clone(*w.Summary)
		w.Summary = &s
	}
	out := make([]harness.SessionEvent, len(w.Events))
	for i, e := range w.Events {
		out[i] = clone(e)
	}
	w.Events = out
	return w
}

func (c *Cached) Recall(ctx context.Context, owner api.Scope, id string) (harness.Window, error) {
	// Read the authorized session head from the canonical repository. This rejects stale cache
	// entries after a writer crashes between COMMIT and cache update, or after archive.
	scope, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID)
	if err != nil {
		return harness.Window{}, err
	}
	if scope.Class == traffic.DrillShadow {
		// A background reload can arrive with only the persisted owner. Carry
		// that compartment into cache failure and sampler notifications too.
		ctx, err = traffic.WithContext(ctx, scope)
		if err != nil {
			return harness.Window{}, err
		}
	}
	s := harness.Session{Owner: owner, ID: id}
	if heads, ok := c.Repository.(interface {
		windowHead(context.Context, api.Scope, string) (uint64, uint64, error)
	}); ok {
		s.LastSeq, s.LineageRevision, err = heads.windowHead(ctx, owner, id)
	} else {
		s, err = c.Repository.Get(ctx, owner, id)
	}
	if err != nil {
		return harness.Window{}, fault.Transport(err)
	}
	key := windowKey(s)
	refresh := time.Duration(0)
	if c.options.RefreshTTLOnHit {
		refresh = c.options.TTL
	}
	// Both probes of this lookup see the same scoped outage. The authorized
	// backing read and its concurrency budget follow the real failure path.
	injected := chaos.CheckFor(ctx, owner.TenantID, owner.UserID, chaos.ValkeyDown)
	read := func(ctx context.Context) (harness.Window, bool, error) {
		if injected != nil {
			return harness.Window{}, false, injected
		}
		probe, cancel := context.WithTimeout(ctx, cacheProbeTimeout)
		defer cancel()
		w, ok, err := c.cache.Load(probe, key, s.LastSeq, refresh)
		return w, err == nil && ok && w.Head == s.LastSeq && w.LineageRevision == s.LineageRevision, fault.Transport(err)
	}
	if w, ok, err := read(ctx); ok {
		return copyWindow(w), nil
	} else if err != nil && !fault.CanRetry(err) {
		return harness.Window{}, err
	}
	if err := ctx.Err(); err != nil {
		return harness.Window{}, err
	}
	wait := c.loads.DoChan(fmt.Sprintf("%s:%d", key, s.LastSeq), func() (any, error) {
		// Shared I/O must outlive individual cancelled callers, but remain bounded.
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		w, ok, cacheErr := read(loadCtx)
		if ok {
			return w, nil
		}
		if cacheErr != nil {
			if !fault.CanRetry(cacheErr) {
				return nil, cacheErr
			}
			budget := &c.liveFallback
			if scope.Class == traffic.DrillShadow {
				budget = &c.drillFallback
			}
			if !budget.admit(c.options) {
				telemetry.RecordCacheDegraded(loadCtx, "limited")
				return nil, ErrFallbackLimited
			}
			defer budget.finish()
			telemetry.RecordCacheDegraded(loadCtx, "fallback")
		}
		w, err := c.Repository.Recall(loadCtx, owner, id)
		if err != nil {
			return nil, fault.Transport(err)
		}
		if (cacheErr == nil || errors.Is(cacheErr, errCorruptProjection)) && w.LineageRevision == s.LineageRevision {
			c.storeWindow(loadCtx, key, w)
		}
		return w, nil
	})
	select {
	case <-ctx.Done():
		return harness.Window{}, ctx.Err()
	case result := <-wait:
		if result.Err != nil {
			return harness.Window{}, result.Err
		}
		return copyWindow(result.Val.(harness.Window)), nil
	}
}

type RedisCache struct {
	client redis.UniversalClient
}

func NewRedisCache(c redis.UniversalClient) *RedisCache {
	return &RedisCache{client: c}
}

// Capacity and permission failures must not load the database on behalf of
// every cache request. Recoverable cluster/transport failures may take the
// owner's bounded snapshot path.
func cacheReadError(err error) error {
	switch {
	case errors.Is(err, redis.ErrPoolExhausted), errors.Is(err, redis.ErrPoolTimeout),
		redis.IsMaxClientsError(err), redis.IsOOMError(err):
		return fault.Limit(time.Second, err)
	case redis.IsLoadingError(err), redis.IsClusterDownError(err), redis.IsTryAgainError(err),
		redis.IsMasterDownError(err), errors.Is(err, redis.ErrClosed):
		return fault.New(fault.TransientUpstream, err)
	default:
		return fault.Transport(err)
	}
}

// Heartbeat is advisory. Neither claims nor fences consult these entries.
// An obsolete writer cannot refresh a successor's key after a takeover.
func (c *RedisCache) Heartbeat(ctx context.Context, run Run, ttl time.Duration) error {
	if _, err := traffic.ForRequest(ctx, run.Owner.TenantID, run.Owner.UserID); err != nil {
		return err
	}
	if run.Owner.Validate() != nil || run.SessionID == "" || run.ID == "" || run.LeaseEpoch == 0 || ttl < time.Millisecond {
		return api.ErrInvalid
	}
	key := ownerkeys.Heartbeat(run.Owner, run.SessionID, run.ID, run.LeaseEpoch)
	return c.setOwnerValue(ctx, key, []byte("1"), ttl)
}

// Erasure publishes a short-lived, owner-scoped fence before removing keys.
// Test it in the publishing command itself so a delayed pre-erasure snapshot
// cannot recreate an already swept window or speculative entry.
var setOwnerValue = redis.NewScript(`
if redis.call("EXISTS", KEYS[2]) == 1 then return 0 end
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
return 1
`)

func (c *RedisCache) setOwnerValue(ctx context.Context, key string, data []byte, ttl time.Duration) error {
	fence, fenceErr := ownerkeys.RequestFence(ctx, key)
	if fenceErr != nil {
		return fenceErr
	}
	if ttl < time.Millisecond {
		return api.ErrInvalid
	}
	return setOwnerValue.Run(ctx, c.client, []string{key, fence}, data, ttl.Milliseconds()).Err()
}

// Decimal heads are left padded to compare uint64 exactly without Lua's float64 conversion.
var readWindow = redis.NewScript(`
if redis.call("EXISTS", KEYS[2]) == 1 then return false end
if redis.call("HGET", KEYS[1], "head") ~= ARGV[1] then return false end
if ARGV[2] ~= "0" then redis.call("PEXPIRE", KEYS[1], ARGV[2]) end
return redis.call("HGETALL", KEYS[1])
`)
var writeWindow = redis.NewScript(`
if redis.call("EXISTS", KEYS[2]) == 1 then return 0 end
local head = redis.call("HGET", KEYS[1], "head")
if head and head > ARGV[1] then return 0 end
redis.call("DEL", KEYS[1])
redis.call("HSET", KEYS[1], "head", ARGV[1], "value", ARGV[2])
redis.call("PEXPIRE", KEYS[1], ARGV[3])
return 1
`)

func (c *RedisCache) Load(ctx context.Context, key string, head uint64, refresh time.Duration) (harness.Window, bool, error) {
	var w harness.Window
	fence, fenceErr := ownerkeys.RequestFence(ctx, key)
	if fenceErr != nil {
		return w, false, fenceErr
	}
	fields, err := readWindow.Run(ctx, c.client, []string{key, fence}, fmt.Sprintf("%020d", head), refresh.Milliseconds()).StringSlice()
	if err == redis.Nil {
		return w, false, nil
	}
	if err != nil {
		return w, false, cacheReadError(err)
	}
	var deltas []harness.SessionEvent
	var foundBase bool
	for i := 0; i+1 < len(fields); i += 2 {
		switch fields[i] {
		case "head":
		case "value":
			foundBase = true
			if err := json.Unmarshal([]byte(fields[i+1]), &w); err != nil {
				return harness.Window{}, false, errCorruptProjection
			}
		default:
			var event harness.SessionEvent
			if err := json.Unmarshal([]byte(fields[i+1]), &event); err != nil {
				return harness.Window{}, false, errCorruptProjection
			}
			deltas = append(deltas, event)
		}
	}
	if !foundBase {
		return harness.Window{}, false, nil
	}
	sort.Slice(deltas, func(i, j int) bool {
		return deltas[i].Seq < deltas[j].Seq
	})
	for _, event := range deltas {
		if event.Seq != w.Head+1 || event.Modality == api.Summary {
			return harness.Window{}, false, nil
		}
		w.Events = append(w.Events, event)
		w.Head = event.Seq
	}
	return w, w.Head == head, nil
}

func (c *RedisCache) Store(ctx context.Context, key string, w harness.Window, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return fmt.Errorf("%w: Redis TTL must be positive", api.ErrInvalid)
	}
	data, err := json.Marshal(w)
	if err != nil {
		return err
	}
	fence, fenceErr := ownerkeys.RequestFence(ctx, key)
	if fenceErr != nil {
		return fenceErr
	}
	return writeWindow.Run(ctx, c.client, []string{key, fence}, fmt.Sprintf("%020d", w.Head), string(data), ttl.Milliseconds()).Err()
}

// Fork and rewind select a new projection key in the committed session row.
// A cache fill from an earlier revision cannot repopulate that key.
func (c *Cached) ForkSession(ctx context.Context, o api.Scope, id, child string, point uint64) (harness.Session, error) {
	backend, ok := c.Repository.(LineageStore)
	if !ok {
		return harness.Session{}, api.ErrForbidden
	}
	return backend.ForkSession(ctx, o, id, child, point)
}
func (c *Cached) RewindSession(ctx context.Context, o api.Scope, id string, point uint64) (harness.Session, error) {
	backend, ok := c.Repository.(LineageStore)
	if !ok {
		return harness.Session{}, api.ErrForbidden
	}
	return backend.RewindSession(ctx, o, id, point)
}
