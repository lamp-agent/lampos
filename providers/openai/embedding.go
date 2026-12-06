package openai

import (
	"context"
	"errors"
	"io"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/attribute"
)

func (p *Client) Embed(ctx context.Context, in []string) (vectors [][]float32, usage model.Usage, err error) {
	if len(in) == 0 {
		return nil, model.Usage{}, errors.New("empty embedding input")
	}
	var r struct {
		Model responseModel `json:"model"`
		Data  []struct {
			Index  *int      `json:"index"`
			Vector []float32 `json:"embedding"`
		} `json:"data"`
		Usage *wireUsage `json:"usage"`
	}
	if telemetry.Enabled() {
		traceCtx, span := telemetry.StartGenAI(ctx, "embeddings", "openai", p.endpoint.Model)
		ctx = traceCtx
		size := 0
		for _, text := range in {
			size += len(text)
		}
		span.SetAttributes(attribute.Int("lamp.input_bytes", size))
		defer func() {
			telemetry.Response(span, string(r.Model))
			if r.Usage != nil && err == nil && usage.ValidateAfter(model.Usage{}) == nil {
				telemetry.RecordUsage(ctx, span, usage.InputTokens, usage.CachedPromptTokens, usage.OutputTokens)
			}
			telemetry.End(span, err)
		}()
	}
	body := map[string]any{"model": p.endpoint.Model, "input": in}
	if p.endpoint.EmbeddingDimensions > 0 {
		body["dimensions"] = p.endpoint.EmbeddingDimensions
	}
	err = p.request(ctx, "openai-embeddings", "/embeddings", body, func(_ context.Context, b io.Reader) error {
		return decodeReply(b, &r)
	})
	if err != nil {
		return nil, model.Usage{}, err
	}
	if len(r.Data) != len(in) {
		return nil, model.Usage{}, errors.New("embedding count mismatch")
	}
	out := make([][]float32, len(in))
	dimensions := len(r.Data[0].Vector)
	if want := p.endpoint.EmbeddingDimensions; want > 0 && dimensions != want {
		return nil, model.Usage{}, errors.New("embedding dimensions mismatch")
	}
	for _, v := range r.Data {
		if v.Index == nil || *v.Index < 0 || *v.Index >= len(out) || out[*v.Index] != nil || dimensions == 0 || len(v.Vector) != dimensions {
			return nil, model.Usage{}, errors.New("invalid embedding index or vector")
		}
		out[*v.Index] = v.Vector
	}
	return out, wireReply{Usage: r.Usage}.tokenUsage().WithPricing(p.endpoint.Pricing), nil
}
