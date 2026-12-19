package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/redis/go-redis/v9"
)

// EventAppender optionally appends one canonical raw event without transferring an
// entire hot window. Applied is also true when the cache already has a newer head.
type EventAppender interface {
	AppendRaw(context.Context, string, harness.SessionEvent, time.Duration) (applied bool, err error)
}

func (c *Cached) Append(ctx context.Context, event harness.SessionEvent, expected uint64) error {
	_, err := c.AppendEvent(ctx, event, expected)
	return err
}

func (c *Cached) AppendEvent(ctx context.Context, event harness.SessionEvent, expected uint64) (harness.SessionEvent, error) {
	if _, err := traffic.ForRequest(ctx, event.Owner.TenantID, event.Owner.UserID); err != nil {
		return harness.SessionEvent{}, err
	}
	committed, err := c.Repository.AppendEvent(ctx, event, expected)
	if err != nil {
		return committed, err
	}
	updateCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	c.publishCommitted(updateCtx, committed)
	// Commit is authoritative. Losing a cache update cannot make a successful write fail.
	return committed, nil
}

func (c *Cached) publishCommitted(ctx context.Context, e harness.SessionEvent) {
	if ctx.Err() != nil {
		return
	}
	session, err := c.Repository.Get(ctx, e.Owner, e.SessionID)
	if err != nil || session.LastSeq != e.Seq || session.ActiveHeadSeqNo != nil {
		return
	}
	key := windowKey(session)
	if fast, ok := c.cache.(EventAppender); ok && e.Modality != api.Summary {
		probe, cancel := context.WithTimeout(ctx, cacheProbeTimeout)
		applied, err := fast.AppendRaw(probe, key, e, c.options.TTL)
		cancel()
		if err != nil {
			telemetry.RecordCacheDegraded(ctx, "write")
		}
		if err != nil || applied {
			return
		}
	}
	var w harness.Window
	if e.Seq > 1 {
		probe, cancel := context.WithTimeout(ctx, cacheProbeTimeout)
		prev, hit, err := c.cache.Load(probe, key, e.Seq-1, 0)
		cancel()
		if err != nil {
			telemetry.RecordCacheDegraded(ctx, "write")
			return
		}
		if !hit || prev.Head != e.Seq-1 {
			// Eviction, lag or an out-of-order publisher: share a snapshot rebuild
			// with concurrent readers. A newer snapshot wins the cache CAS.
			_, _ = c.Recall(ctx, e.Owner, e.SessionID)
			return
		}
		w = copyWindow(prev)
	}
	if e.Modality == api.Summary {
		summary := contracts.CloneEvent(e)
		w.Summary = &summary
		tail := w.Events[:0]
		for _, raw := range w.Events {
			if raw.Seq > e.CoveredThrough {
				tail = append(tail, raw)
			}
		}
		w.Events = tail
	} else {
		w.Events = append(w.Events, contracts.CloneEvent(e))
	}
	w.Head = e.Seq
	w.LineageRevision = session.LineageRevision
	c.storeWindow(ctx, key, w)
}

// A snapshot plus incremental hash fields avoids an O(window-size) rewrite on
// every token-bearing message. Summary commits periodically fold the deltas.
var appendRaw = redis.NewScript(`
if redis.call("EXISTS",KEYS[2]) == 1 then return 1 end
local head = redis.call("HGET",KEYS[1],"head")
if head and head >= ARGV[2] then return 1 end
if not head then
  if ARGV[1] ~= "00000000000000000000" then return 0 end
  redis.call("HSET",KEYS[1],"value","{}")
elseif head ~= ARGV[1] then
  return 0
end
redis.call("HSET",KEYS[1],"head",ARGV[2],ARGV[2],ARGV[3])
redis.call("PEXPIRE",KEYS[1],ARGV[4])
return 1
`)

func (c *RedisCache) AppendRaw(ctx context.Context, key string, e harness.SessionEvent, ttl time.Duration) (bool, error) {
	if e.Seq == 0 || e.Modality == api.Summary || ttl < time.Millisecond {
		return false, api.ErrInvalid
	}
	data, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	fence, fenceErr := ownerkeys.RequestFence(ctx, key)
	if fenceErr != nil {
		return false, fenceErr
	}
	n, err := appendRaw.Run(ctx, c.client, []string{key, fence}, fmt.Sprintf("%020d", e.Seq-1), fmt.Sprintf("%020d", e.Seq), string(data), ttl.Milliseconds()).Int64()
	return n == 1, err
}
