package engine

import (
	"context"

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
	m := meter(ctx)
	if m == nil || !m.limits.Enabled() && m.receipts == nil {
		return p.EmbeddingProvider.Embed(ctx, input)
	}
	c := quota.Charge{Operation: "embedding:" + uuid(), Embedding: true}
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
	out, u, err := p.EmbeddingProvider.Embed(ctx, input)
	return out, u, m.finish(ctx, r, u, "", err)
}
