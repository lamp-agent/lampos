package gateway

import (
	"context"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func (s *service) configureMemoryWeaver(ctx context.Context, opts *engine.Config, c *clients) error {
	if s.db == nil || s.config.Storage.Driver != "postgres" {
		return nil
	}
	db := memory.Postgres{DB: s.db}
	opts.TemporalMemory = db
	if _, ok := s.config.Providers.Routes[providers.MemoryRerank]; ok {
		reranker, err := c.registry.RerankFor(c.rerankers)
		if err != nil {
			return err
		}
		opts.MemoryReranker = engine.MeteredReranker(reranker)
	}
	if _, ok := s.config.Providers.Routes[providers.MemoryEmbedding]; ok {
		embedding, err := c.registry.EmbeddingFor(c.embeddings)
		if err != nil {
			return err
		}
		opts.MemoryEmbedding = engine.MeteredEmbedding(embedding)
	}
	if s.roles.Harness {
		chat, err := c.chatFor(ctx, providers.MemoryWeaver)
		if err != nil {
			return err
		}
		w := memory.Weaver{Store: db, Chat: engine.MeteredCompactor(chat), Embedding: opts.MemoryEmbedding}
		opts.WeaveMemory = func(ctx context.Context, r store.Run, ss harness.Session, p engine.HarnessProfile, from, to uint64) error {
			if p.MemoryPolicy != registry.GlobalAndAgent && p.MemoryPolicy != registry.AgentOnly {
				return registry.ErrUnauthorizedForAgent
			}
			return w.Run(ctx, ss, memory.Lease{RunID: r.ID, Owner: r.LeaseOwner, Epoch: r.LeaseEpoch}, p.MemoryPolicy == registry.GlobalAndAgent, from, to)
		}
		opts.ConsolidateMemory = func(ctx context.Context, r store.Run, ss harness.Session, p engine.HarnessProfile) error {
			if p.MemoryPolicy != registry.GlobalAndAgent && p.MemoryPolicy != registry.AgentOnly {
				return registry.ErrUnauthorizedForAgent
			}
			return db.Consolidate(ctx, memory.ConsolidationScope{
				Session: ss, Global: p.MemoryPolicy == registry.GlobalAndAgent,
				Lease: memory.Lease{RunID: r.ID, Owner: r.LeaseOwner, Epoch: r.LeaseEpoch},
			})
		}
	}
	return nil
}
