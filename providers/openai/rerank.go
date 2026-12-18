package openai

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

// Rerank restores the input order from the ranked /v1/rerank response.
func (p *Client) Rerank(ctx context.Context, query string, docs []string) (scores []float64, usage model.Usage, err error) {
	if len(docs) == 0 || len(docs) > 32 || strings.TrimSpace(query) == "" {
		return nil, usage, errors.New("invalid rerank batch")
	}
	ctx, span := telemetry.StartGenAI(ctx, "rerank", "openai", p.endpoint.Model)
	defer func() {
		if usage != (model.Usage{}) {
			telemetry.RecordUsage(ctx, span, usage.InputTokens, usage.CachedPromptTokens, usage.OutputTokens)
		}
		telemetry.End(span, err)
	}()
	var reply struct {
		Results []struct {
			Index *int     `json:"index"`
			Score *float64 `json:"relevance_score"`
		} `json:"results"`
		Usage *wireUsage `json:"usage"`
	}
	body := map[string]any{"model": p.endpoint.Model, "query": query, "documents": docs, "top_n": len(docs)}
	err = p.request(ctx, "rerank", "/rerank", body, func(_ context.Context, b io.Reader) error {
		return decodeReply(io.LimitReader(b, 1<<20), &reply)
	})
	if err != nil {
		return nil, usage, err
	}
	usage = wireReply{Usage: reply.Usage}.tokenUsage()
	if usage.InputTokens == 0 {
		usage.InputTokens = usage.TotalTokens
	}
	if usage.OutputTokens != 0 || usage.ValidateAfter(model.Usage{}) != nil {
		return nil, model.Usage{}, errors.New("invalid rerank usage")
	}
	usage = usage.WithPricing(p.endpoint.Pricing)
	if len(reply.Results) != len(docs) {
		return nil, usage, errors.New("rerank count mismatch")
	}
	scores = make([]float64, len(docs))
	seen := make([]bool, len(docs))
	for _, row := range reply.Results {
		if row.Index == nil || *row.Index < 0 || *row.Index >= len(scores) || seen[*row.Index] ||
			row.Score == nil || *row.Score < 0 || *row.Score > 1 {
			return nil, usage, errors.New("invalid rerank index or score")
		}
		seen[*row.Index] = true
		scores[*row.Index] = *row.Score
	}
	return scores, usage, nil
}
