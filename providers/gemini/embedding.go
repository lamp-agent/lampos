package gemini

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/attribute"
)

type embedRequest struct {
	Model      string  `json:"model"`
	Content    content `json:"content"`
	Dimensions int     `json:"outputDimensionality,omitempty"`
}

type embedding struct {
	Values []float32 `json:"values"`
}

type embedReply struct {
	Embedding  *embedding  `json:"embedding"`
	Embeddings []embedding `json:"embeddings"`
	Usage      *wireUsage  `json:"usageMetadata"`
	Error      *wireError  `json:"error"`
}

func (p *Client) Embed(ctx context.Context, input []string) (vectors [][]float32, usage model.Usage, err error) {
	if p.endpoint.Protocol != "gemini-embeddings" || len(input) == 0 {
		return nil, usage, errors.New("Gemini embeddings require an embedding endpoint and input")
	}
	if telemetry.Enabled() {
		traceCtx, span := telemetry.StartGenAI(ctx, "embeddings", "gemini", p.endpoint.Model)
		ctx = traceCtx
		var size int
		for _, text := range input {
			size += len(text)
		}
		span.SetAttributes(attribute.Int("lamp.input_bytes", size))
		defer func() {
			if usage.InputTokens != 0 {
				telemetry.RecordUsage(ctx, span, usage.InputTokens, usage.CachedPromptTokens, usage.OutputTokens)
			}
			telemetry.End(span, err)
		}()
	}

	name := "models/" + strings.TrimPrefix(p.endpoint.Model, "models/")
	requests := make([]embedRequest, 0, len(input))
	for _, text := range input {
		requests = append(requests, embedRequest{
			Model:      name,
			Content:    content{Parts: []part{{Text: &text}}},
			Dimensions: p.endpoint.EmbeddingDimensions,
		})
	}
	method := "embedContent"
	var request any = requests[0]
	if len(requests) > 1 {
		method = "batchEmbedContents"
		request = map[string][]embedRequest{"requests": requests}
	}
	body, err := json.Marshal(request)
	if err != nil {
		return nil, usage, err
	}
	var reply embedReply
	if err = p.request(ctx, p.endpoint.Model, method, false, body, func(_ context.Context, b io.Reader) error { return decodeReply(b, &reply) }); err != nil {
		return nil, usage, err
	}
	if reply.Usage != nil {
		_, measured, err := reply.Usage.tokenUsage(wireUsage{})
		if err != nil || measured.ValidateAfter(model.Usage{}) != nil {
			return nil, usage, fault.New(fault.InternalInvariant, errors.New("invalid Gemini embedding usage"))
		}
		usage = measured.WithPricing(p.endpoint.Pricing)
	}
	if reply.Error != nil {
		return nil, usage, reply.Error.fault()
	}
	outputs := reply.Embeddings
	if reply.Embedding != nil && len(outputs) == 0 && len(input) == 1 {
		outputs = []embedding{*reply.Embedding}
	}
	if len(outputs) != len(input) {
		return nil, usage, fault.New(fault.InternalInvariant, errors.New("Gemini embedding count mismatch"))
	}
	dimensions := p.endpoint.EmbeddingDimensions
	if dimensions == 0 {
		dimensions = len(outputs[0].Values)
	}
	vectors = make([][]float32, len(outputs))
	for i, out := range outputs {
		if dimensions == 0 || len(out.Values) != dimensions {
			return nil, usage, fault.New(fault.InternalInvariant, errors.New("Gemini embedding dimension mismatch"))
		}
		vectors[i] = out.Values
	}
	return vectors, usage, nil
}
