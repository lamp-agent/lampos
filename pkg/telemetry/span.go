package telemetry

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.38.0"
	"go.opentelemetry.io/otel/trace"
)

var disabledSpan = trace.SpanFromContext(context.Background())

// Start accepts static operation names and metadata. Use Content for user,
// model or tool text. The disabled path returns the original context and a
// separate inert span, so End cannot close a caller's span.
func Start(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	p := active.Load()
	if p == nil {
		if privateTelemetry(ctx) {
			return detachTrace(ctx), disabledSpan
		}
		return ctx, disabledSpan
	}
	if len(attrs) == 0 {
		return p.startSpan(ctx, name)
	}
	// Keep the variadic backing array on the caller's stack on the disabled
	// path. The active SDK is allowed to retain the supplied attributes.
	if extra := correlationAttributes(attrs); extra != (Correlation{}) {
		ctx = WithCorrelation(ctx, extra)
	}
	return p.startSpan(ctx, name, trace.WithAttributes(slices.Clone(attrs)...))
}

// End never passes an error's text to the SDK. Provider and RPC errors may
// include prompts, signed URLs, credentials or request and response bodies.
func End(span trace.Span, err error) {
	if span == nil || !span.IsRecording() {
		return
	}
	if err != nil {
		code := "error"
		switch {
		case errors.Is(err, context.Canceled):
			code = "cancelled"
		case errors.Is(err, context.DeadlineExceeded):
			code = "timeout"
		}
		span.SetStatus(codes.Error, "")
		span.SetAttributes(attribute.String("error.type", code))
	}
	span.End()
}

func WithAgentID(ctx context.Context, id string) context.Context {
	if id == AgentID(ctx) {
		return ctx
	}
	return WithCorrelation(ctx, Correlation{AgentID: id})
}

func AgentID(ctx context.Context) string { return CorrelationFrom(ctx).AgentID }

func App(id string) attribute.KeyValue     { return attribute.String("lamp.app_id", id) }
func Agent(id string) attribute.KeyValue   { return attribute.String("lamp.agent_id", id) }
func Version(n int) attribute.KeyValue     { return attribute.Int("lamp.agent_version", n) }
func Session(id string) attribute.KeyValue { return attribute.String("lamp.session_id", id) }
func Run(id string) attribute.KeyValue     { return attribute.String("lamp.run_id", id) }
func Step(n int) attribute.KeyValue        { return attribute.Int("lamp.step_no", n) }

// SetModelRoute records the router's bounded tier and decision labels.
func SetModelRoute(span trace.Span, tier, reason string) {
	if span.IsRecording() {
		span.SetAttributes(attribute.String("lamp.router.tier", tier), attribute.String("lamp.router.reason", reason))
	}
}

func SandboxTier(tier string) attribute.KeyValue {
	return attribute.String("lamp.sandbox.from_tier", tier)
}
func SandboxDriver(driver string) attribute.KeyValue {
	return attribute.String("lamp.sandbox.driver", driver)
}
func Tool(name string) attribute.KeyValue      { return semconv.GenAIToolName(name) }
func Operation(name string) attribute.KeyValue { return semconv.GenAIOperationNameKey.String(name) }

// Provider model identifiers and finish reasons can be supplied by a remote
// service. Accept symbolic names only, never free-form response content.
var identifier = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.:_/-]{0,191}$`)
var credential = regexp.MustCompile("(?i)(?:^|[^a-z0-9])(?:sk[-_]|rk_live_|gh[pousr]_|github_pat_|xox[baprs]-|AKIA|ASIA|eyJ[^. ]+\\.)")

func safeIdentifier(value string) bool {
	return identifier.MatchString(value) && !credential.MatchString(value) && !strings.Contains(value, "://")
}

func StartGenAI(ctx context.Context, operation, system, model string) (context.Context, trace.Span) {
	p := active.Load()
	if p == nil {
		if privateTelemetry(ctx) {
			return detachTrace(ctx), disabledSpan
		}
		return ctx, disabledSpan
	}
	attrs := []attribute.KeyValue{Operation(operation)}
	if safeIdentifier(system) {
		attrs = append(attrs, attribute.String("gen_ai.system", system))
	}
	if safeIdentifier(model) {
		attrs = append(attrs, semconv.GenAIRequestModel(model))
	}
	if agent := AgentID(ctx); agent != "" {
		attrs = append(attrs, Agent(agent))
	}
	if operation == "chat" {
		projection, _ := ctx.Value(modelContextKey{}).([]attribute.KeyValue)
		attrs = append(attrs, projection...)
	}
	return p.startSpan(ctx, operation, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
}

func Response(span trace.Span, model string, finishReasons ...string) {
	if span == nil || !span.IsRecording() {
		return
	}
	if safeIdentifier(model) {
		span.SetAttributes(semconv.GenAIResponseModel(model))
	}
	var reasons []string
	for _, reason := range finishReasons {
		switch reason {
		case "stop", "length", "tool_calls", "function_call", "content_filter", "end_turn", "max_tokens", "stop_sequence", "tool_use", "cancelled", "completed", "failed", "incomplete", "error":
			reasons = append(reasons, reason)
		}
	}
	if len(reasons) > 0 {
		span.SetAttributes(semconv.GenAIResponseFinishReasons(reasons...))
	}
}

// FirstToken receives the timestamp captured at delivery of the first actual
// token or audio frame. Callers own per-stream deduplication.
func FirstToken(span trace.Span, at time.Time) {
	if span != nil && span.IsRecording() {
		span.AddEvent("gen_ai.first_token", trace.WithTimestamp(at))
	}
}

func RecordUsage(ctx context.Context, span trace.Span, input, cached, output int64) {
	if privateTelemetry(ctx) || input < 0 || cached < 0 || cached > input || output < 0 {
		return
	}
	if span != nil && span.IsRecording() {
		span.SetAttributes(semconv.GenAIUsageInputTokensKey.Int64(input),
			semconv.GenAIUsageOutputTokensKey.Int64(output),
			attribute.Int64("lamp.usage.cached_input_tokens", cached),
			attribute.Int64("lamp.context.cached_prompt_tokens", cached),
			attribute.Int64("gen_ai.usage.cache_read.input_tokens", cached))
	}
	RecordTokens(ctx, AgentID(ctx), input, cached, output)
}
