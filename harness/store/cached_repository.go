package store

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
)

func (c *Cached) ReadCanvas(ctx context.Context, o api.Scope, sid, id string, rev int) (wire.Document, error) {
	if repo, ok := c.Repository.(wire.Store); ok {
		return repo.ReadCanvas(ctx, o, sid, id, rev)
	}
	return wire.Document{}, api.ErrForbidden
}

func (c *Cached) CanvasHistory(ctx context.Context, o api.Scope, sid, id string, before, limit int) ([]wire.Revision, error) {
	if repo, ok := c.Repository.(wire.Store); ok {
		return repo.CanvasHistory(ctx, o, sid, id, before, limit)
	}
	return nil, api.ErrForbidden
}

func (c *Cached) WriteCanvas(ctx context.Context, o api.Scope, sid string, a wire.Actor, e wire.Edit) (wire.Document, error) {
	if repo, ok := c.Repository.(wire.Store); ok {
		return repo.WriteCanvas(ctx, o, sid, a, e)
	}
	return wire.Document{}, api.ErrForbidden
}

func (c *Cached) CanvasRevisionVisible(ctx context.Context, o api.Scope, sid, id string, rev int) (bool, error) {
	if reader, ok := c.Repository.(interface {
		CanvasRevisionVisible(context.Context, api.Scope, string, string, int) (bool, error)
	}); ok {
		return reader.CanvasRevisionVisible(ctx, o, sid, id, rev)
	}
	return false, api.ErrForbidden
}

type evalDocumentReader interface {
	EvalDocumentStateAt(context.Context, api.Scope, string, uint64, uint64) (HarvestDocumentState, error)
}

func (c *Cached) EvalDocumentStateAt(ctx context.Context, owner api.Scope, sid string, before, lineage uint64) (HarvestDocumentState, error) {
	r, ok := c.Repository.(evalDocumentReader)
	if !ok {
		return HarvestDocumentState{}, api.ErrForbidden
	}
	return r.EvalDocumentStateAt(ctx, owner, sid, before, lineage)
}

func (c *Cached) Ingress(ctx context.Context, m ExternalMessage) (IngressReceipt, error) {
	backend, ok := c.Repository.(ExternalIngress)
	if !ok {
		return IngressReceipt{}, api.ErrInvalid
	}
	receipt, err := backend.Ingress(ctx, m)
	if err == nil && !receipt.Duplicate {
		cacheCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		c.publishCommitted(cacheCtx, receipt.Event)
	}
	return receipt, err
}

func (c *Cached) LookupIngressReceipt(ctx context.Context, m ExternalMessage) (IngressReceipt, bool, error) {
	backend, ok := c.Repository.(ExternalIngress)
	if !ok {
		return IngressReceipt{}, false, api.ErrInvalid
	}
	return backend.LookupIngressReceipt(ctx, m)
}

func (c *Cached) SearchAgentRange(ctx context.Context, owner api.Scope, dotID, agentID string, includeGlobal bool, query string, history bool, window *harness.MemoryRange) ([]harness.Memory, error) {
	if temporal, ok := c.Repository.(harness.TemporalAgentMemoryStore); ok {
		return temporal.SearchAgentRange(ctx, owner, dotID, agentID, includeGlobal, query, history, window)
	}
	if window != nil || history {
		return nil, api.ErrInvalid
	}
	return c.SearchAgent(ctx, owner, dotID, agentID, includeGlobal, query)
}

func (c *Cached) CheckTimelinePoint(ctx context.Context, o api.Scope, id string, seq uint64, redo bool) error {
	reader, ok := c.Repository.(TimelinePointReader)
	if !ok {
		return api.ErrForbidden
	}
	return reader.CheckTimelinePoint(ctx, o, id, seq, redo)
}

func (c *Cached) LoadMemoryRanks(ctx context.Context, digest string) []byte {
	if cache, ok := c.cache.(MemoryRankCache); ok {
		return cache.LoadMemoryRanks(ctx, digest)
	}
	return nil
}

func (c *Cached) StoreMemoryRanks(ctx context.Context, digest string, data []byte, ttl time.Duration) {
	if cache, ok := c.cache.(MemoryRankCache); ok {
		cache.StoreMemoryRanks(ctx, digest, data, ttl)
	}
}

func (r *RedisCache) LoadMemoryRanks(ctx context.Context, digest string) []byte {
	data, err := r.client.GetRange(ctx, digest, 0, 16384).Bytes()
	if err != nil || len(data) > 16384 {
		return nil
	}
	return data
}

func (r *RedisCache) StoreMemoryRanks(ctx context.Context, digest string, data []byte, ttl time.Duration) {
	if ttl < time.Millisecond || ttl > 30*time.Second || len(data) > 16384 {
		return
	}
	_ = r.setOwnerValue(ctx, digest, data, ttl)
}
