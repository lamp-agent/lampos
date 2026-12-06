package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Registered by the same public contract used from outside the engine. No
// callback can inspect the live turn's tool authorization or IFC state.
type orderedHook struct {
	plugin.Base
	middleware.Hooks
	priority int
	events   *[]string
	fault    func()
}

func (h orderedHook) Priority() int { return h.priority }
func (h orderedHook) record(ctx context.Context, hook string, e middleware.Event) error {
	if harness.ToolRunID(ctx) != "" || e.RunID == "" || e.Step < 1 || e.AgentID == "" {
		return errors.New("invalid middleware scope")
	}
	if h.events != nil {
		*h.events = append(*h.events, fmt.Sprintf("%s.%s.%d", h.Name, hook, e.Step))
	}
	return nil
}
func (h orderedHook) OnBeforeContextBuild(ctx context.Context, e middleware.Event) error {
	if e.Step == 1 && h.fault != nil {
		h.fault()
	}
	return h.record(ctx, "context", e)
}
func (h orderedHook) OnAfterModelTurn(ctx context.Context, e middleware.Event) error {
	return h.record(ctx, "model", e)
}
func (h orderedHook) OnBeforeToolExec(ctx context.Context, e middleware.Event) error {
	return h.record(ctx, "before."+e.ToolName, e)
}
func (h orderedHook) OnAfterToolExec(ctx context.Context, e middleware.Event) error {
	return h.record(ctx, "after."+e.ToolName, e)
}
func (h orderedHook) OnRunComplete(ctx context.Context, e middleware.Event) error {
	return h.record(ctx, e.Status, e)
}

func TestDurableMiddlewareOnionAndFaultIsolation(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	meter, err := telemetry.Init(t.Context(), "lamp-runtime", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := meter.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	r := plugin.NewRegistry()
	if err := middleware.RegisterBuiltins(r); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	var calls []string
	release := make(chan struct{})
	defer close(release)
	for _, m := range []orderedHook{
		{Base: plugin.Base{Name: "out", Slot: plugin.SlotHarnessMiddleware}, priority: 800, events: &calls},
		{Base: plugin.Base{Name: "slow", Slot: plugin.SlotHarnessMiddleware}, priority: 150, fault: func() { <-release }},
		{Base: plugin.Base{Name: "panic", Slot: plugin.SlotHarnessMiddleware}, priority: 150, fault: func() { panic("boom") }},
		{Base: plugin.Base{Name: "in", Slot: plugin.SlotHarnessMiddleware}, priority: 10, events: &calls},
		{Base: plugin.Base{Name: "disabled", Slot: plugin.SlotHarnessMiddleware}, priority: 1, events: &calls},
	} {
		budget := time.Second
		if m.Name == "slow" {
			budget = 100 * time.Millisecond
		}
		if err := r.Register(m, nil, plugin.WithTimeout(budget), plugin.WithFailurePolicy(plugin.FailOpen)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	_, s, err := db.EnsureDot(t.Context(), api.Scope{TenantID: "t", UserID: "u"})
	if err != nil {
		t.Fatal(err)
	}
	reg := &ifcDispatchTools{}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"web_fetch", "publish_report"}
	p.BlockUnaligned = true
	model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := req.Messages[len(req.Messages)-1]
		if last.Role == api.User {
			return batch(emit, ifcDispatchCalls(false)...)
		}
		if last.ToolCallID != "publish" || !strings.Contains(last.Parts[0].Text, "IFC_BLOCKED") {
			return errors.New("tainted tool was not blocked")
		}
		return finish(emit)
	}}
	h, err := NewProfileFixture(Config{Plugins: r, Primary: p, Tools: reg, Store: db, Durable: &crashCodeStore{RunStore: db},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	for _, id := range []string{api.MiddlewareIFC, api.MiddlewareSkillBarrier, api.MiddlewareArtifact, "not_installed"} {
		if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "denied", TurnInput{Text: "run", Overrides: RunOverrides{DisabledMiddleware: []string{id}}}); err == nil {
			t.Fatal("disabled", id)
		}
	}
	ctx, root := telemetry.Start(t.Context(), "admit")
	_, err = h.SubmitRun(ctx, s.Owner, s.ID, "accepted", TurnInput{Text: "summarize", Overrides: RunOverrides{DisabledMiddleware: []string{"disabled"}}})
	root.End()
	if err != nil {
		t.Fatal(err)
	}
	result, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
	if err != nil || result.Status != store.RunCompleted || len(reg.log()) != 1 || reg.log()[0].Name != "web_fetch" {
		t.Fatal(err, result.Status, reg.log())
	}
	want := []string{
		"in.context.1", "out.context.1", "out.model.1", "in.model.1",
		"in.before.web_fetch.1", "out.before.web_fetch.1", "out.after.web_fetch.1", "in.after.web_fetch.1",
		"in.context.2", "out.context.2", "out.model.2", "in.model.2", "out.COMPLETED.2", "in.COMPLETED.2",
	}
	if !slices.Equal(calls, want) {
		t.Fatalf("hooks %v, want %v", calls, want)
	}
	var metrics metricdata.ResourceMetrics
	if err := meter.Reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	failures := map[string]int64{}
	for _, scope := range metrics.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "lamp_plugin_failures_total" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				id, _ := point.Attributes.Value("plugin_id")
				reason, _ := point.Attributes.Value("reason")
				failures[id.AsString()+"/"+reason.AsString()] += point.Value
			}
		}
	}
	if failures["panic/panic"] != 1 || failures["slow/timeout"] != 1 {
		t.Fatal(failures)
	}
}

func TestMiddlewareAblationsChangeOnlySelectedProjection(t *testing.T) {
	m := &memoryFixture{}
	var seen [][2]bool
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		var state [2]bool
		for _, msg := range req.Messages {
			for _, part := range msg.Parts {
				state[0] = state[0] || strings.Contains(part.Text, "likes pears")
				state[1] = state[1] || strings.Contains(part.Text, "canvas pinned here")
			}
		}
		seen = append(seen, state)
		return finish(emit)
	}}
	h, s := setup(t, Config{Memory: m, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	m.dot, m.owner = s.DotID, s.Owner
	ctx := WithEvaluationDocuments(t.Context(), nil, "canvas pinned here")
	for _, ids := range [][]string{nil, {api.MiddlewareMemory}, {api.MiddlewareTail}, {api.MiddlewareMemory, api.MiddlewareTail}} {
		if err := h.RunTurn(ctx, s.Owner, s.ID, TurnInput{Text: "food", Overrides: RunOverrides{DisabledMiddleware: ids}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(seen, [][2]bool{{true, true}, {false, true}, {true, false}, {false, false}}) {
		t.Fatal(seen)
	}
}

type notePlugin struct {
	plugin.Base
	middleware.Hooks
}

func (notePlugin) ContextData(_ context.Context, e middleware.Event) (string, error) {
	if e.Step == 1 {
		return "third-party observation", nil
	}
	return "", nil
}

func TestMiddlewareContextDataIsBoundedAndTainted(t *testing.T) {
	r := plugin.NewRegistry()
	if err := middleware.RegisterBuiltins(r); err != nil {
		t.Fatal(err)
	}
	if err := r.Register(notePlugin{Base: plugin.Base{Name: "local-note", Slot: plugin.SlotHarnessMiddleware}}, nil, plugin.WithFailurePolicy(plugin.FailOpen)); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"publish_report"}
	p.BlockUnaligned = true
	reg := &ifcDispatchTools{}
	step := 0
	model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		step++
		last := req.Messages[len(req.Messages)-1]
		if step == 1 {
			if !req.Messages[0].CacheBreakpoint || last.TrustLevel != api.UntrustedExternal || last.StartsUserTurn() || last.UntrustedSource != "middleware" || !strings.Contains(last.Parts[0].Text, "lamp_untrusted_data_") || !ifc.Snapshot(ctx).IsTainted || !slices.Equal(ifc.OwnerPrompts(ctx), []string{"owner-only"}) {
				return errors.New("extension data lost provenance")
			}
			return batch(emit, call("publish", "publish_report", "{}"))
		}
		if last.Role != api.Tool || !strings.Contains(last.Parts[0].Text, "IFC_BLOCKED") {
			return errors.New("untrusted enrichment authorized an effect")
		}
		return finish(emit)
	}}
	h, s := setup(t, Config{Plugins: r, Tools: reg, Primary: p, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err := h.RunTurn(t.Context(), s.Owner, s.ID, TurnInput{Text: "owner-only"}, nil); err != nil || len(reg.log()) != 0 || step != 2 {
		t.Fatal(err, reg.log(), step)
	}
}

func TestMiddlewareSpeculationAblationSuppressesEarlyRead(t *testing.T) {
	reg := newPrefetchTools()
	close(reg.release)
	model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if req.Messages[len(req.Messages)-1].Role == api.Tool {
			return finish(emit)
		}
		hint := call("read", "file_read", "{}")
		if err := hintTool(emit, hint); err != nil {
			return err
		}
		return batch(emit, hint)
	}}
	h, db, s, ledger := newPrefetchHarness(t, reg, model, func() bool { return true })
	if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "no-prefetch", TurnInput{Text: "read", Overrides: RunOverrides{DisabledMiddleware: []string{api.MiddlewareSpeculation}}}); err != nil {
		t.Fatal(err)
	}
	result, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
	if err != nil || result.Status != store.RunCompleted || !reg.meteredEarly.Load() || reg.reads.Load() != 1 || ledger.tools.Load() != 1 {
		t.Fatal(result.Status, err, reg.reads.Load(), ledger.tools.Load(), reg.meteredEarly.Load())
	}
}
