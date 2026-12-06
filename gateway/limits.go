package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/redis/go-redis/v9"
)

type RateLimitConfig struct {
	Requests int           `yaml:"requests"`
	Window   time.Duration `yaml:"window"`
}

type tenantBucket struct {
	used int
	end  time.Time
}

type tenantLimiter struct {
	cfg       RateLimitConfig
	shared    redis.Scripter
	now       func() time.Time
	mu        sync.Mutex
	buckets   map[string]tenantBucket
	nextSweep time.Time
}

func newTenantLimiter(cfg RateLimitConfig, cache *redis.Client) (*tenantLimiter, error) {
	if cfg.Requests < 0 || cfg.Window < 0 || (cfg.Requests > 0 && cfg.Window < time.Millisecond) {
		return nil, errors.New("rate limit requires nonnegative requests and a positive millisecond window")
	}
	if cfg.Requests == 0 {
		return nil, nil
	}
	l := &tenantLimiter{cfg: cfg, now: time.Now}
	if cache != nil {
		l.shared = cache
	} else {
		l.buckets = make(map[string]tenantBucket)
	}
	return l, nil
}

// Return -1 when admitted, otherwise the milliseconds left until the tenant can retry.
// A single operation owns expiry so a server crash cannot leave an immortal counter.
var takeTenantSlot = redis.NewScript(`
local used = tonumber(redis.call("GET", KEYS[1]) or "0")
if used >= tonumber(ARGV[1]) then
  local ttl = redis.call("PTTL", KEYS[1])
  if ttl < 0 then redis.call("PEXPIRE", KEYS[1], ARGV[2]); return tonumber(ARGV[2]) end
  return ttl
end
if used == 0 then redis.call("SET", KEYS[1], 1, "PX", ARGV[2])
else redis.call("INCR", KEYS[1]) end
return -1
`)

func (l *tenantLimiter) admit(ctx context.Context, tenant string) (bool, time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	if l == nil {
		return true, 0, nil
	}
	tenantID := strings.TrimPrefix(tenant, "prewarm\x00")
	if c, ok := traffic.FromContext(ctx); ok && c.TenantID != tenantID {
		return false, 0, api.ErrForbidden
	}
	prefix := "lamp:"
	if id := strings.TrimPrefix(tenantID, "app."); traffic.Reserved(id) {
		prefix = ownerkeys.DrillCacheNamespace(id)
		if prefix == "" {
			return false, 0, api.ErrForbidden
		}
	}
	if l.shared != nil {
		digest := sha256.Sum256([]byte(tenant))
		key := prefix + "gateway:limit:v1:" + hex.EncodeToString(digest[:])
		ms, err := takeTenantSlot.Run(ctx, l.shared, []string{key}, l.cfg.Requests, l.cfg.Window.Milliseconds()).Int64()
		if err != nil {
			return false, 0, fmt.Errorf("rate limit storage: %w", err)
		}
		return ms < 0, time.Duration(max(ms, 0)) * time.Millisecond, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if !now.Before(l.nextSweep) {
		for k, b := range l.buckets {
			if !now.Before(b.end) {
				delete(l.buckets, k)
			}
		}
		l.nextSweep = now.Add(l.cfg.Window)
	}
	b := l.buckets[tenant]
	if !now.Before(b.end) {
		b = tenantBucket{end: now.Add(l.cfg.Window)}
	}
	if b.used >= l.cfg.Requests {
		return false, b.end.Sub(now), nil
	}
	b.used++
	l.buckets[tenant] = b
	return true, 0, nil
}

func (s *service) admit(w http.ResponseWriter, r *http.Request, owner api.Scope) bool {
	if _, err := traffic.ForRequest(r.Context(), owner.TenantID, owner.UserID); err != nil {
		fail(w, err)
		return false
	}
	if !s.roles.Gateway {
		return true
	}
	// Hint traffic must never consume the tenant's foreground request slots.
	if r.Pattern == prewarmRoute {
		w.Header().Set("Cache-Control", "no-store")
		ok, _, err := s.limits.admit(r.Context(), "prewarm\x00"+owner.TenantID)
		if err != nil || !ok {
			shedPrewarm(r.Context())
			w.WriteHeader(http.StatusNoContent)
			return false
		}
		return s.allowActiveOwner(w, r, owner)
	}
	ok, retry, err := s.limits.admit(r.Context(), owner.TenantID)
	if err != nil {
		callProblem(w, http.StatusServiceUnavailable, "rate_limit_unavailable")
		return false
	}
	if !ok {
		seconds := int64(retry / time.Second)
		if retry%time.Second != 0 {
			seconds++
		}
		w.Header().Set("Retry-After", strconv.FormatInt(max(seconds, 1), 10))
		callProblem(w, http.StatusTooManyRequests, "tenant_rate_limit")
		return false
	}
	return s.allowActiveOwner(w, r, owner)
}
