package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/gateway/interop/mcp"
	"github.com/redis/go-redis/v9"
)

// The anonymous admission index holds only opaque handle digests and
// deadlines. All caller and session state shares the owner's erasure slot.
type valkeyMCPSessions struct {
	cache  *redis.Client
	issuer string
}

func newValkeyMCPSessions(cache *redis.Client) valkeyMCPSessions {
	return valkeyMCPSessions{cache: cache, issuer: rand.Text()}
}

// Each issuer bounds its own handshake admissions. Peers release the same
// anonymous slot on DELETE. Losing the issuer never invalidates a handshake.
type cachedMCPSession struct {
	mcp.Session
	Issuer string
}

type mcpKeys struct {
	session, caller, fence, capacityPrefix, digest string
}

func mcpSessionKeys(ctx context.Context, ref mcp.SessionRef) (mcpKeys, error) {
	c, err := traffic.ForRequest(ctx, ref.Owner.TenantID, ref.Owner.UserID)
	if err != nil {
		return mcpKeys{}, err
	}
	prefix := ownerkeys.CachePrefix(ref.Owner) + "mcp:"
	capacity := "lamp:mcp:capacity:"
	if c.Class == traffic.DrillShadow {
		capacity = ownerkeys.DrillCacheNamespace(c.DrillID) + "mcp:capacity:"
	}
	digest := hex.EncodeToString(ref.ID[:])
	caller := prefix + ref.Key
	return mcpKeys{session: caller + ":" + digest, caller: caller, fence: ownerkeys.ErasureFence(ref.Owner), capacityPrefix: capacity, digest: digest}, nil
}

var mcpCapacity = redis.NewScript(`
local now = redis.call('TIME')
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now[1] * 1000 + math.floor(now[2] / 1000))
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then return 0 end
if redis.call('ZADD', KEYS[1], 'NX', ARGV[2], ARGV[1]) == 0 then return -1 end
local newest = redis.call('ZREVRANGE', KEYS[1], 0, 0, 'WITHSCORES')
redis.call('PEXPIREAT', KEYS[1], newest[2])
return 1`)

var mcpCreate = redis.NewScript(`
if redis.call('EXISTS', KEYS[3]) ~= 0 then return -1 end
local now = redis.call('TIME')
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now[1] * 1000 + math.floor(now[2] / 1000))
if redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[4]) then return 0 end
if not redis.call('SET', KEYS[1], ARGV[1], 'PXAT', ARGV[3], 'NX') then return -2 end
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[2])
local newest = redis.call('ZREVRANGE', KEYS[2], 0, 0, 'WITHSCORES')
redis.call('PEXPIREAT', KEYS[2], newest[2])
return 1`)

func (s valkeyMCPSessions) Create(ctx context.Context, ref mcp.SessionRef, session mcp.Session) error {
	k, err := mcpSessionKeys(ctx, ref)
	if err != nil {
		return err
	}
	value, err := json.Marshal(cachedMCPSession{Session: session, Issuer: s.issuer})
	if err != nil {
		return err
	}
	until := session.Expires.UnixMilli()
	capacity := k.capacityPrefix + s.issuer
	ok, err := mcpCapacity.Run(ctx, s.cache, []string{capacity}, k.digest, until, mcp.MaxSessions).Int()
	if err != nil {
		return err
	}
	if ok < 0 {
		return api.ErrConflict
	}
	if ok == 0 {
		return api.ErrQuotaExceeded
	}
	result, err := mcpCreate.Run(ctx, s.cache, []string{k.session, k.caller, k.fence}, value, k.digest, until, mcp.MaxPerCaller).Int()
	if err != nil {
		// Creation may have committed. Its anonymous reservation expires
		// independently even if this process never returns.
		return err
	}
	if result == 1 {
		return nil
	}
	_ = s.cache.ZRem(ctx, capacity, k.digest).Err()
	switch result {
	case -1:
		return api.ErrForbidden
	case -2:
		return api.ErrConflict
	default:
		return api.ErrQuotaExceeded
	}
}

var mcpRead = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) ~= 0 then return false end
return redis.call('GET', KEYS[1])`)

var mcpCompareAndSet = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) ~= 0 then return -1 end
local current = redis.call('GET', KEYS[1])
if not current then return -1 end
if current ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
return 1`)

func (s valkeyMCPSessions) Update(ctx context.Context, ref mcp.SessionRef, change func(*mcp.Session) error) error {
	k, err := mcpSessionKeys(ctx, ref)
	if err != nil {
		return err
	}
	keys := []string{k.session, k.fence}
	for range 32 {
		value, err := mcpRead.Run(ctx, s.cache, keys).Text()
		if errors.Is(err, redis.Nil) {
			return mcp.ErrSessionNotFound
		}
		if err != nil {
			return err
		}
		var session cachedMCPSession
		if err := json.Unmarshal([]byte(value), &session); err != nil {
			return err
		}
		if session.Key != ref.Key || !time.Now().Before(session.Expires) {
			return mcp.ErrSessionNotFound
		}
		if err := change(&session.Session); err != nil {
			return err
		}
		next, err := json.Marshal(session)
		if err != nil {
			return err
		}
		updated, err := mcpCompareAndSet.Run(ctx, s.cache, keys, value, next).Int()
		if err != nil {
			return err
		}
		switch updated {
		case 1:
			return nil
		case -1:
			return mcp.ErrSessionNotFound
		}
	}
	return errors.New("MCP session update contention")
}

var mcpDelete = redis.NewScript(`
if redis.call('EXISTS', KEYS[3]) ~= 0 then return false end
local current = redis.call('GETDEL', KEYS[1])
if not current then return false end
redis.call('ZREM', KEYS[2], ARGV[1])
return current`)

func (s valkeyMCPSessions) Delete(ctx context.Context, ref mcp.SessionRef) error {
	k, err := mcpSessionKeys(ctx, ref)
	if err != nil {
		return err
	}
	value, err := mcpDelete.Run(ctx, s.cache, []string{k.session, k.caller, k.fence}, k.digest).Text()
	if errors.Is(err, redis.Nil) {
		return mcp.ErrSessionNotFound
	}
	if err != nil {
		return err
	}
	var session cachedMCPSession
	if err := json.Unmarshal([]byte(value), &session); err != nil {
		return err
	}
	// A lost capacity release heals at the original handshake deadline.
	_ = s.cache.ZRem(ctx, k.capacityPrefix+session.Issuer, k.digest).Err()
	return nil
}
