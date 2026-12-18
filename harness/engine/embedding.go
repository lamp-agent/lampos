package engine

import (
	"context"

	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/providers"
)

type meteredEmbedding struct{ providers.EmbeddingProvider }

// MeteredEmbedding charges each physical embedding batch to the run's current
// billing scope. It shares the inference step and token ledger with generation.
func MeteredEmbedding(p providers.EmbeddingProvider) providers.EmbeddingProvider {
	if p == nil {
		return nil
	}
	if _, ok := p.(meteredEmbedding); ok {
		return p
	}
	return meteredEmbedding{p}
}
func (p meteredEmbedding) Embed(ctx context.Context, input []string) ([][]float32, providers.Usage, error) {
	return meteredRetrieval(ctx, "embedding", input, func() ([][]float32, providers.Usage, error) {
		return p.EmbeddingProvider.Embed(ctx, input)
	})
}

type meteredReranker struct{ provider providers.RerankProvider }

func MeteredReranker(p providers.RerankProvider) memory.Reranker {
	if p == nil {
		return nil
	}
	return meteredReranker{p}
}

func (p meteredReranker) Rerank(ctx context.Context, query string, docs []string) ([]float64, error) {
	scores, _, err := meteredRetrieval(ctx, "rerank", append([]string{query}, docs...), func() ([]float64, providers.Usage, error) {
		return p.provider.Rerank(ctx, query, docs)
	})
	return scores, err
}

// Both retrieval models consume input tokens without generating a completion.
func meteredRetrieval[T any](ctx context.Context, kind string, input []string, call func() ([]T, providers.Usage, error)) ([]T, providers.Usage, error) {
	m := meter(ctx)
	if m == nil || !m.limits.Enabled() && m.receipts == nil {
		return call()
	}
	c := quota.Charge{Operation: kind + ":" + uuid(), Embedding: true}
	if m.limits.TokenLimited() {
		for _, s := range input {
			c.Prompt += int64(len(s)) + 16
		}
		c.Prompt = max(c.Prompt, m.limits.MaxPromptTokens)
	}
	r := quota.Reservation{Charge: c}
	if m.limits.Enabled() {
		var err error
		r, err = m.ledger.Reserve(ctx, m.scope, m.limits, c)
		if err != nil {
			return nil, providers.Usage{}, err
		}
	}
	out, u, err := call()
	return out, u, m.finish(ctx, r, u, "", err)
}
