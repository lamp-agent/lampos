package store

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/harness"
)

// Facts and core blocks may be shared by several sessions. The counter
// therefore belongs to the authenticated user, including their tenant.
type MemoryGenerationReader interface {
	MemoryGeneration(context.Context, harness.Session) (uint64, error)
}

func (m *Memory) MemoryGeneration(ctx context.Context, s harness.Session) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.find(s.Owner, s.ID)
	if err != nil || h.session.DotID != s.DotID || h.session.AgentID != s.AgentID || h.session.LineageRevision != s.LineageRevision || h.session.Topology == "GROUP" {
		return 0, ErrNotFound
	}
	return m.memoryGen[s.Owner], nil
}

func (p *Postgres) MemoryGeneration(ctx context.Context, s harness.Session) (uint64, error) {
	var gen uint64
	err := p.db.QueryRowContext(ctx, `SELECT u.memory_gen FROM users u JOIN dots d ON d.user_id=u.id
		JOIN sessions s ON s.dot_id=d.id JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id AND b.enabled
		WHERE u.tenant_id=$1 AND u.subject=$2 AND NOT u.erasing AND s.id=$3 AND s.dot_id=$4 AND s.agent_id=$5
		AND s.status='ACTIVE' AND s.topology='DIRECT' AND s.lineage_revision=$6`,
		tenantDigest(s.Owner.TenantID), s.Owner.UserID, s.ID, s.DotID, s.AgentID, s.LineageRevision).Scan(&gen)
	return gen, pgError(err)
}

// Only the bounded, opaque rank list and hashed token set enter Valkey.
// A cache error is a miss, never a reason to fail a committed turn.
type MemoryRankCache interface {
	LoadMemoryRanks(context.Context, string) []byte
	StoreMemoryRanks(context.Context, string, []byte, time.Duration)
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
