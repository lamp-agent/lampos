package mediagen

import (
	"context"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Provider job IDs, reference names, media bytes and signed download URLs
// never enter the span. Polls remain distinguishable from billable submissions.
func startMedia(ctx context.Context, system, model, kind, prompt string) (context.Context, trace.Span) {
	ctx, span := telemetry.StartGenAI(ctx, "generate_media", system, model)
	if span.IsRecording() {
		span.SetAttributes(attribute.String("lamp.media.operation", kind), attribute.Int("lamp.input_bytes", len(prompt)))
		if prompt != "" {
			telemetry.Content(span, "gen_ai.input.messages", prompt)
		}
	}
	return ctx, span
}
