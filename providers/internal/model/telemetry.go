package model

import (
	"context"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ChatObservation belongs to one provider request. Usage frames are cumulative,
// so only the last valid receipt contributes to the counters.
type ChatObservation struct {
	ctx         context.Context
	span        trace.Span
	start       time.Time
	response    string
	finish      string
	usage       Usage
	reported    bool
	outputBytes int
	capture     bool
	output      strings.Builder
}

func ObserveChat(ctx context.Context, q ChatRequest, system, fallback string) (context.Context, *ChatObservation) {
	if !telemetry.Enabled() {
		return ctx, nil
	}
	name := q.Model
	if name == "" {
		name = fallback
	}
	ctx, span := telemetry.StartGenAI(ctx, "chat", system, name)
	observation := &ChatObservation{ctx: ctx, span: span, start: time.Now(), capture: telemetry.CaptureFor(span)}
	var size int
	for _, message := range q.Messages {
		for _, part := range message.Parts {
			size += len(part.Text)
		}
		for _, call := range message.ToolCalls {
			size += len(call.Arguments)
		}
	}
	span.SetAttributes(attribute.Int("lamp.input_bytes", size))
	if observation.capture {
		// A follow-up request may end with a tool receipt. Never serialize
		// system prompts, URLs, tool bodies or private reasoning here.
		for i := len(q.Messages) - 1; i >= 0; i-- {
			m := q.Messages[i]
			if !m.StartsUserTurn() || m.CacheBreakpoint {
				continue
			}
			if len(m.Parts) == 1 && m.Parts[0].ImageURL == "" {
				telemetry.Content(span, "gen_ai.input.messages", m.Parts[0].Text)
			}
			break
		}
	}
	return ctx, observation
}

// CaptureText assembles visible output before redacting it. Streaming token
// boundaries can split credentials and incomplete responses must be discarded.
func (o *ChatObservation) CaptureText(text string) {
	if o == nil || !o.capture || text == "" {
		return
	}
	if len(text) > telemetry.MaxContentBytes-o.output.Len() {
		o.output.Reset()
		o.capture = false
		return
	}
	o.output.WriteString(text)
}

func (o *ChatObservation) Observe(response, finish string, usage *Usage, size int) {
	if o == nil {
		return
	}
	if response != "" {
		o.response = response
	}
	if finish != "" {
		o.finish = finish
	}
	if usage != nil && usage.ValidateAfter(o.usage) == nil {
		o.reported, o.usage = true, *usage
	}
	o.outputBytes += size
}

// Delta runs before handing the fragment to the consumer. Role-only frames,
// empty deltas, finish markers and usage receipts are not generated tokens.
func (o *ChatObservation) Delta(response string, d ChatDelta) {
	if o == nil {
		return
	}
	size := d.tokenBytes()
	if size > 0 && !o.start.IsZero() {
		now := time.Now()
		telemetry.FirstToken(o.span, now)
		telemetry.RecordTTFT(o.ctx, now.Sub(o.start))
		o.start = time.Time{}
	}
	o.Observe(response, d.FinishReason, d.Usage, size)
	o.CaptureText(d.Text)
}

func (o *ChatObservation) End(err error) {
	if o == nil {
		return
	}
	telemetry.Response(o.span, o.response, o.finish)
	if o.reported {
		telemetry.RecordUsage(o.ctx, o.span, o.usage.InputTokens, o.usage.CachedPromptTokens, o.usage.OutputTokens)
	}
	if err == nil && o.capture && o.output.Len() > 0 && (o.finish == "stop" || o.finish == "tool_calls") {
		telemetry.Content(o.span, "gen_ai.output.messages", o.output.String())
	}
	o.span.SetAttributes(attribute.Int("lamp.output_bytes", o.outputBytes))
	telemetry.End(o.span, err)
}
