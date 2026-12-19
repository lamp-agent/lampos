package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/durable"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func sessionCorrelation(s harness.Session) telemetry.Correlation {
	return telemetry.Correlation{
		AppID: s.AppID, UserID: s.Owner.UserID, SessionID: s.ID, Topology: s.Topology,
		AgentID: s.AgentID, AgentName: s.AgentID, AgentVersion: s.AgentVersion,
	}
}

func agentContext(ctx context.Context, s harness.Session, p HarnessProfile, run string, step int) context.Context {
	info := sessionCorrelation(s)
	info.Canary, info.RunID, info.StepNo = p.canary, run, step
	return telemetry.WithCorrelation(ctx, info)
}

// Attribute a call to the same visible mounts and pinned summary that were
// used to assemble its context, even if a newer summary has since appeared.
func modelContext(ctx context.Context, state *viewState, p HarnessProfile, w harness.Window) context.Context {
	if !telemetry.Enabled() {
		return ctx
	}
	var epoch uint64
	if w.Summary != nil {
		epoch = w.Summary.Seq
	}
	var digests []string
	for _, lease := range visibleLeases(state, p) {
		if digest := lease.Mount.BundleDigest; skillbundle.ValidDigest(digest) {
			digests = append(digests, digest)
		}
	}
	slices.Sort(digests)
	return telemetry.WithModelContext(ctx, slices.Compact(digests), epoch)
}

func agentAttributes(span trace.Span, s harness.Session) {
	span.SetAttributes(telemetry.Agent(s.AgentID), telemetry.Version(s.AgentVersion), telemetry.Session(s.ID))
	if s.AppID != "" {
		span.SetAttributes(telemetry.App(s.AppID))
	}
}

func endExecution(span trace.Span, err error) {
	// A human interaction and a detached job both release the worker normally.
	var waiting *codeWait
	if errors.Is(err, errInteractionWaiting) || errors.As(err, &waiting) {
		err = nil
	}
	telemetry.End(span, err)
}

func startAgent(ctx context.Context) (context.Context, trace.Span) {
	ctx, span := telemetry.Start(ctx, "invoke_agent", telemetry.Operation("invoke_agent"))
	correlation := telemetry.CorrelationFrom(ctx)
	telemetry.NameAgentInvocation(span, correlation.AgentID)
	telemetry.StampCorrelation(span, correlation)
	return ctx, span
}

// A fan-out needs one event per edge, since repeated span attributes
// would overwrite all but the last child. Record only committed admissions.
func recordDelegation(ctx context.Context, parent, child, agent, kind string, budget int64) {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	if parent == "" {
		parent = telemetry.CorrelationFrom(ctx).RunID
	}
	attrs := []attribute.KeyValue{
		attribute.String("lamp.child_run_id", child),
		attribute.String("lamp.child_agent_id", agent),
		attribute.String("lamp.delegation_kind", kind),
		attribute.Int64("lamp.allocated_token_budget", budget),
	}
	if parent != "" {
		attrs = append(attrs, attribute.String("lamp.parent_run_id", parent))
	}
	span.AddEvent("lamp.agent.delegated", trace.WithAttributes(attrs...))
}

// Only authorized calls enter the trace. An unrecognized model-supplied name
// could itself contain arbitrary user text.
func startTool(ctx context.Context, s harness.Session, call providers.ToolCall) (context.Context, trace.Span) {
	ctx, span := telemetry.Start(ctx, "execute_tool", telemetry.Operation("execute_tool"), telemetry.Tool(call.Name),
		attribute.Int("lamp.tool.input_bytes", len(call.Arguments)))
	agentAttributes(span, s)
	if m := meter(ctx); m != nil {
		span.SetAttributes(telemetry.Run(m.scope.Run))
	}
	if len(call.Arguments) <= telemetry.MaxContentBytes && captureToolContent(span, call.Name) {
		captureToolJSON(span, "gen_ai.tool.call.arguments", []byte(call.Arguments))
	}
	return ctx, span
}

// Browser inputs and DOM text may contain arbitrary private values without
// recognizable field names. The same applies to scripts wrapping those calls.
// Even opt-in content tracing gets only sizes and approved tool metadata.
func captureToolContent(span trace.Span, name string) bool {
	return telemetry.CaptureFor(span) && name != "run_skill_script" && name != "run_tool_script" &&
		!strings.HasPrefix(name, "computer_browser_") && !strings.HasPrefix(name, "computer_desktop_") && !strings.HasPrefix(name, "browser_") && !strings.HasPrefix(name, "edge_")
}

// Resolve JSON escapes before redaction. An escaped prefix such as
// "\u0073k-" must not hide a credential from the text scrubber.
func captureToolJSON(span trace.Span, key string, body []byte) {
	if len(body) > telemetry.MaxContentBytes || !json.Valid(body) {
		return
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var value any
	if dec.Decode(&value) != nil {
		return
	}
	// MCP image/audio blocks and embedded resource blobs, and edge file
	// receipts can contain raw base64 without a data: URI. Never send the
	// surrounding payload to a text redactor, even in local debug mode.
	var opaque func(any, int) bool
	opaque = func(v any, depth int) bool {
		if depth > 32 {
			return true
		}
		switch x := v.(type) {
		case map[string]any:
			for field, item := range x {
				name := strings.ToLower(field)
				if strings.Contains(name, "base64") || name == "blob" || name == "bytes" {
					return true
				}
				if name == "data" {
					if _, text := item.(string); text {
						return true
					}
				}
				if opaque(item, depth+1) {
					return true
				}
			}
		case []any:
			for _, item := range x {
				if opaque(item, depth+1) {
					return true
				}
			}
		case string:
			// Some adapters return a serialized JSON receipt in a text block.
			s := strings.TrimSpace(x)
			if strings.HasPrefix(s, "{") || strings.HasPrefix(s, "[") {
				var nested any
				return json.Unmarshal([]byte(s), &nested) == nil && opaque(nested, depth+1)
			}
		}
		return false
	}
	if opaque(value, 0) {
		return
	}
	// Use the exact decoded representation inspected above, even for duplicate keys.
	body, err := json.Marshal(value)
	if err != nil {
		return
	}
	telemetry.Content(span, key, string(body))
}

func toolOutput(span trace.Span, name string, output json.RawMessage) {
	span.SetAttributes(attribute.Int("lamp.tool.output_bytes", len(output)))
	if len(output) <= telemetry.MaxContentBytes && captureToolContent(span, name) {
		captureToolJSON(span, "gen_ai.tool.call.result", output)
	}
}

func (s *runStep) resumeSwarm(ctx context.Context, group string) (context.Context, trace.Span) {
	ctx, span := telemetry.Start(ctx, "lamp.swarm.resume", telemetry.Run(s.run.ID), telemetry.Step(s.c.ModelStep))
	traces, ok := s.h.cfg.Durable.(store.RunTraceStore)
	if !ok || !span.IsRecording() {
		return ctx, span
	}
	observation, err := traces.SwarmTrace(ctx, s.run, group)
	if err != nil {
		s.h.cfg.Logger.WarnContext(ctx, "swarm trace links unavailable", "run_id", s.run.ID)
		return ctx, span
	}
	// The model performing the synthesis runs in the next checkpoint of
	// this invocation. Link the invocation too, so it retains the fan-in.
	invocation := durable.InvocationSpan(ctx, s.run)
	timing := []attribute.KeyValue{
		attribute.Int64("lamp.swarm.barrier_wait_ms", observation.BarrierWaitMS),
		attribute.Int64("lamp.swarm.fastest_member_ms", observation.FastestMemberMS),
		attribute.Int64("lamp.swarm.slowest_straggler_ms", observation.SlowestStragglerMS),
	}
	if observation.StragglerAgentID != "" {
		timing = append(timing, attribute.String("lamp.swarm.straggler_agent_id", observation.StragglerAgentID))
	}
	span.SetAttributes(timing...)
	if invocation != nil {
		invocation.SetAttributes(timing...)
	}
	for _, link := range observation.Links {
		telemetry.Link(span, link.TraceParent, link.TraceState)
		if invocation != nil {
			telemetry.Link(invocation, link.TraceParent, link.TraceState)
		}
	}
	return ctx, span
}
