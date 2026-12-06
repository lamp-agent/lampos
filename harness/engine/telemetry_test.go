package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func runtimeRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "lamp-runtime", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return p.Recorder
}

func spanValue(span sdktrace.ReadOnlySpan, name string) string {
	for _, a := range span.Attributes() {
		if string(a.Key) == name {
			return a.Value.AsString()
		}
	}
	return ""
}

func TestBrowserAndScriptSpansExcludeBodiesEvenWithCapture(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "lamp-runtime", telemetry.Config{ContentCaptureMode: "REDACTED_SAMPLED", ContentSampleRatio: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	const args = `{"text":"private-workflow-parameter"}`
	output := json.RawMessage(`{"dom_hint":"private-browser-state"}`)
	names := []string{"computer_browser_type", "browser_fill", "computer_browser_snapshot", "run_skill_script", "run_tool_script", "inspect"}
	for _, name := range names {
		_, span := startTool(t.Context(), harness.Session{}, providers.ToolCall{Name: name, Arguments: args})
		toolOutput(span, name, output)
		telemetry.End(span, nil)
	}
	spans := p.Recorder.Ended()
	if len(spans) != len(names) {
		t.Fatal("missing tool spans")
	}
	for i, span := range spans {
		attrs := fmt.Sprint(span.Attributes(), span.Events(), span.Status())
		if names[i] == "inspect" {
			if !strings.Contains(attrs, "private-workflow-parameter") || !strings.Contains(attrs, "private-browser-state") {
				t.Fatal("opt-in fixture did not enable capture")
			}
		} else if strings.Contains(attrs, "private-") || !strings.Contains(attrs, "lamp.tool.input_bytes") || !strings.Contains(attrs, "lamp.tool.output_bytes") {
			t.Errorf("unexpected content or missing size metadata for %s", names[i])
		}
	}
}

func verifyBarrierLinks(t *testing.T, spans []sdktrace.ReadOnlySpan, root trace.SpanContext, parent string, want int) {
	t.Helper()
	children := make(map[trace.SpanID]string)
	edges := make(map[string]bool)
	var barrier sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.SpanContext().TraceID() != root.TraceID() {
			t.Fatalf("detached span %s", span.Name())
		}
		switch span.Name() {
		case "invoke_agent coordinator", "invoke_agent researcher":
			if run := spanValue(span, "lamp.run_id"); run != parent && run != "" {
				children[span.SpanContext().SpanID()] = run
				if spanValue(span, "langfuse.version") != "researcher@v1" || spanValue(span, "gen_ai.agent.id") != "researcher" {
					t.Fatal("child inherited coordinator attribution")
				}
			}
		case "execute_tool":
			for _, event := range span.Events() {
				if event.Name != "lamp.agent.delegated" {
					continue
				}
				values := map[string]string{}
				for _, attr := range event.Attributes {
					values[string(attr.Key)] = attr.Value.Emit()
				}
				child := values["lamp.child_run_id"]
				if child == "" || edges[child] || values["lamp.parent_run_id"] != parent ||
					values["lamp.delegation_kind"] != "spawn_swarm" || values["lamp.allocated_token_budget"] != "10000" {
					t.Fatalf("missing or duplicate fan-out edge: %v", values)
				}
				edges[child] = true
			}
		case "lamp.swarm.resume":
			if barrier != nil {
				t.Fatal("duplicate barrier")
			}
			barrier = span
		}
	}
	if barrier == nil || len(barrier.Links()) != want || len(edges) != want || spanValue(barrier, "lamp.swarm.straggler_agent_id") != "researcher" {
		t.Fatalf("expected one barrier linked to %d members", want)
	}
	seen := map[string]bool{}
	for _, l := range barrier.Links() {
		id := children[l.SpanContext.SpanID()]
		if l.SpanContext.TraceID() != root.TraceID() || !edges[id] || seen[id] {
			t.Fatal("barrier link does not reference a distinct child invocation")
		}
		seen[id] = true
	}
}

func TestTraceScriptReplaySkipsMemoizedToolSpans(t *testing.T) {
	recorder := runtimeRecorder(t)
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db, crashAt: 2}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ReadOnly}}
	calls := []providers.ToolCall{codeCall("script", fiveCalls)}
	a, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	b, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	ctx, root := telemetry.Start(t.Context(), "admit")
	_, err := a.SubmitRun(ctx, s.Owner, s.ID, "script", TurnInput{Text: "private-case@example.invalid"})
	root.End()
	if err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, a, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) {
		t.Fatalf("expected saved inner receipt followed by lost response, got %v", err)
	}
	if err = db.ReleaseRunLease(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	r, err = untilCodeStops(t, b, claimStepTest(t, db, "second"))
	if err != nil || r.Status != store.RunCompleted {
		t.Fatal(r.Status, err)
	}
	outer := map[trace.SpanID]bool{}
	var inner []trace.SpanID
	for _, span := range recorder.Ended() {
		if span.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Fatalf("detached span %s", span.Name())
		}
		evidence := fmt.Sprint(span.Attributes(), span.Events(), span.Status())
		if strings.Contains(evidence, "private-case") || strings.Contains(evidence, "Math.random") {
			t.Fatal("raw prompt or script in default telemetry")
		}
		if span.Name() == "execute_tool" {
			switch spanValue(span, "gen_ai.tool.name") {
			case "run_tool_script":
				outer[span.SpanContext().SpanID()] = true
			case "lookup":
				inner = append(inner, span.Parent().SpanID())
			}
		}
	}
	if len(outer) != 2 || len(inner) != 5 {
		t.Fatalf("expected two script attempts and five live calls, got %d and %d", len(outer), len(inner))
	}
	for _, parent := range inner {
		if !outer[parent] {
			t.Fatal("inner tool was detached from script")
		}
	}
}

func TestOfflineTracingBindsToolToAgentWithoutRecordingContent(t *testing.T) {
	recorder := runtimeRecorder(t)
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"inspect"}
	reg := &fixtures{invoke: func(ctx context.Context, _ providers.ToolCall) (json.RawMessage, error) {
		if telemetry.AgentID(ctx) != "dot-default" {
			return nil, errors.New("missing agent identity")
		}
		return json.RawMessage(`{"answer":"private-tool-result"}`), nil
	}}
	model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if telemetry.AgentID(ctx) != "dot-default" {
			t.Error("model call missing agent identity")
		}
		if req.Messages[len(req.Messages)-1].Role == api.User {
			return batch(emit, call("private-call-id", "inspect", `{"payload":"private-args"}`))
		}
		return finish(emit)
	}}
	var logs bytes.Buffer
	h, session := setup(t, Config{Logger: slog.New(telemetry.NewLogHandler(&logs, nil)), Primary: p, Tools: reg, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}})
	ctx, root := telemetry.Start(t.Context(), "bff")
	err := h.RunTurn(ctx, session.Owner, session.ID, TurnInput{Text: "private-prompt@example.invalid"}, nil)
	root.End()
	if err != nil {
		t.Fatal(err)
	}
	if _, e := h.invoke(t.Context(), session, harness.SessionEvent{}, p, nil, call("private-id", "private customer note", "{}")); e == nil {
		t.Fatal("allowed an unregistered tool")
	}
	if !strings.Contains(logs.String(), toolCallDigest("private-call-id")) || strings.Contains(logs.String(), "private") {
		t.Fatalf("unsafe tool log %s", logs.String())
	}
	var invocation, tool sdktrace.ReadOnlySpan
	var plans []sdktrace.ReadOnlySpan
	steps := map[trace.SpanID]trace.SpanID{}
	for _, span := range recorder.Ended() {
		if span.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Fatalf("detached span %s", span.Name())
		}
		if strings.Contains(fmt.Sprint(span.Attributes(), span.Events(), span.Status()), "private-") {
			t.Fatal("raw prompt or tool body in default telemetry")
		}
		switch span.Name() {
		case "plan":
			plans = append(plans, span)
		case "invoke_agent " + session.AgentID:
			invocation = span
		case "execute_tool":
			tool = span
		case "lamp.agent.step":
			steps[span.SpanContext().SpanID()] = span.Parent().SpanID()
		}
	}
	if invocation == nil || tool == nil || len(steps) != 2 || tool.Status().Code == codes.Error ||
		invocation.Parent().SpanID() != root.SpanContext().SpanID() || steps[tool.Parent().SpanID()] != invocation.SpanContext().SpanID() ||
		spanValue(tool, "gen_ai.tool.name") != "inspect" || spanValue(tool, "lamp.agent_id") != session.AgentID {
		t.Fatal("missing or incorrectly parented offline tool span")
	}
	if len(plans) != 2 {
		t.Fatalf("got %d plans for two model steps", len(plans))
	}
	for _, plan := range plans {
		if plan.Parent().SpanID() != invocation.SpanContext().SpanID() || spanValue(plan, "gen_ai.operation.name") != "plan" ||
			spanValue(plan, "gen_ai.conversation.id") != session.ID || spanValue(plan, "langfuse.version") != "dot-default@v1" ||
			spanValue(plan, "lamp.run_id") != spanValue(invocation, "lamp.run_id") {
			t.Fatal("planning lost the active agent or invocation")
		}
	}
}
