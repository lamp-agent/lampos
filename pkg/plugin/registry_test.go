package plugin_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/trace"
)

type component struct {
	plugin.Base
	log    *[]string
	config string
	fail   bool
}

func (p *component) Init(_ context.Context, h plugin.HostContext) error {
	*p.log = append(*p.log, "init "+p.Name)
	p.config = string(h.Config)
	return nil
}
func (p *component) Start(context.Context) error {
	*p.log = append(*p.log, "start "+p.Name)
	if p.fail {
		panic("private startup error")
	}
	return nil
}
func (p *component) Close(context.Context) error {
	*p.log = append(*p.log, "close "+p.Name)
	return nil
}
func (p *component) HealthCheck(context.Context) error {
	if p.fail {
		panic("private health error")
	}
	return nil
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestGraphConfigurationAndShutdown(t *testing.T) {
	ctx := t.Context()
	r := plugin.NewRegistry()
	var log []string
	b := &component{Base: plugin.Base{Name: "base", Slot: plugin.SlotProvider}, log: &log}
	e := &component{Base: plugin.Base{Name: "adapter", Slot: plugin.SlotToolAndPack, Schema: json.RawMessage(`{
		"type":"object","required":["default"],"additionalProperties":false,
		"properties":{"default":{"type":"integer","minimum":1,"default":42,"examples":[21],"description":"private"}}
	}`)}, log: &log}
	for _, cfg := range []string{"{}", `{"default":0}`, `{"default":"secret"}`, `{"default":1,"extra":42}`, `{}{}`} {
		err := r.Register(e, json.RawMessage(cfg))
		if !errors.Is(err, plugin.ErrInvalid) || strings.Contains(err.Error(), "secret") {
			t.Fatalf("schema validation: %v", err)
		}
	}
	cfg := json.RawMessage(`{"default":7}`)
	must(t, r.Register(e, cfg, plugin.WithDependencies("base")))
	cfg[0] = '!'
	must(t, r.Register(b, nil))
	if err := r.Register(b, nil); !errors.Is(err, plugin.ErrDuplicate) {
		t.Fatal(err)
	}
	if len(log) > 0 {
		t.Fatalf("registration initialized %v", log)
	}
	if err := r.Call(ctx, "base", "exec", func(context.Context) error { return nil }); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatal(err)
	}
	desc := r.Describe()
	pub := string(desc[0].ConfigSchema)
	if strings.Contains(pub, "private") || strings.Contains(pub, "42") || strings.Contains(pub, "21") || !strings.Contains(pub, `"default":{"minimum":1`) {
		t.Fatal(pub)
	}
	desc[0].ConfigSchema[0] = '!'
	desc[0].Dependencies[0] = "overwritten"
	must(t, r.Start(ctx))
	must(t, r.Start(ctx))
	if e.config != `{"default":7}` || b.config != "{}" {
		t.Fatalf("unexpected config %q %q", e.config, b.config)
	}
	if err := r.Register(b, nil); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatal(err)
	}
	if got, ok := r.LookupKind("base", plugin.SlotProvider); !ok || got != b {
		t.Fatal("provider lookup")
	}
	if _, ok := r.LookupKind("base", plugin.SlotBFFEnricher); ok {
		t.Fatal("wrong slot")
	}
	live := r.List(ctx)
	if live[0].ID != "base" || live[1].Health != "healthy" || string(live[1].ConfigSchema) != pub || live[1].Dependencies[0] != "base" {
		t.Fatal(live)
	}
	e.fail = true
	if r.List(ctx)[1].Health != "unhealthy" {
		t.Fatal("health panic not reported")
	}
	must(t, r.Close(ctx))
	must(t, r.Close(ctx))
	want := []string{"init base", "start base", "init adapter", "start adapter", "close adapter", "close base"}
	if !slices.Equal(log, want) {
		t.Fatalf("lifecycle %v", log)
	}
}

func TestInvalidGraphNeverStartsAndFailedStartRollsBack(t *testing.T) {
	for _, cycle := range []bool{false, true} {
		r := plugin.NewRegistry()
		var log []string
		must(t, r.Register(&component{Base: plugin.Base{Name: "a", Slot: plugin.SlotProvider}, log: &log}, nil, plugin.WithDependencies("b")))
		if cycle {
			must(t, r.Register(&component{Base: plugin.Base{Name: "b", Slot: plugin.SlotProvider}, log: &log}, nil, plugin.WithDependencies("a")))
		}
		if err := r.Start(t.Context()); !errors.Is(err, plugin.ErrInvalid) || len(log) != 0 {
			t.Fatalf("cycle=%t, %v, %v", cycle, err, log)
		}
	}
	r := plugin.NewRegistry()
	var log []string
	for _, name := range []string{"c", "a", "b"} {
		must(t, r.Register(&component{Base: plugin.Base{Name: name, Slot: plugin.SlotBFFEnricher}, log: &log, fail: name == "b"}, nil, plugin.WithFailurePolicy(plugin.FailOpen)))
	}
	if err := r.Start(t.Context()); !errors.Is(err, plugin.ErrPanic) || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
	must(t, r.Close(t.Context()))
	if !slices.Equal(log, []string{"init a", "start a", "init b", "start b", "close b", "close a"}) {
		t.Fatal(log)
	}
}

func TestValidationRejectsUnknownSlotsRemoteSchemasAndFailOpenGates(t *testing.T) {
	r := plugin.NewRegistry()
	for _, b := range []plugin.Base{
		{Name: "unknown", Slot: plugin.Kind("remote")},
		{Name: "url", Slot: plugin.SlotProvider, Schema: json.RawMessage(`{"$ref":"https://example.invalid/remote"}`)},
		{Name: "private", Slot: plugin.SlotProvider, Schema: json.RawMessage(`{"properties":{"optional":{"enum":[{"v":"Bearer should-not-leak"}]}}}`)},
		{Name: "bad id", Slot: plugin.SlotProvider},
	} {
		if err := r.Register(b, nil); !errors.Is(err, plugin.ErrInvalid) {
			t.Fatal(err)
		}
	}
	for _, b := range []plugin.Base{
		{Name: "driver", Slot: plugin.SlotSandboxDriver},
		{Name: "provider", Slot: plugin.SlotProvider},
		{Name: "tool", Slot: plugin.SlotToolAndPack},
		{Name: "trigger", Slot: plugin.SlotTriggerAdapter},
		{Name: "middleware.taint_ifc", Slot: plugin.SlotHarnessMiddleware},
		{Name: "middleware.skill_two_phase_barrier", Slot: plugin.SlotHarnessMiddleware},
		{Name: "middleware.artifact_offload", Slot: plugin.SlotHarnessMiddleware},
	} {
		if err := r.Register(b, nil, plugin.WithFailurePolicy(plugin.FailOpen)); !errors.Is(err, plugin.ErrInvalid) {
			t.Fatalf("allowed %s", b.ID())
		}
	}
}

func TestFailuresAreMeasuredBeforeFallback(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	ctx := t.Context()
	sdk, err := telemetry.Init(ctx, "plugin-test", telemetry.Config{})
	must(t, err)
	defer sdk.Shutdown(context.Background())
	ctx, parent := telemetry.Start(ctx, "invoke_agent")
	defer parent.End()
	r := plugin.NewRegistry()
	must(t, r.Register(plugin.Base{Name: "optional", Slot: plugin.SlotBFFEnricher, Release: "1.1.0-rc.1+build.22"}, nil, plugin.WithFailurePolicy(plugin.FailOpen), plugin.WithHookTimeout("slow", 100*time.Millisecond)))
	must(t, r.Register(plugin.Base{Name: "gate", Slot: plugin.SlotHarnessMiddleware}, nil))
	must(t, r.Start(ctx))
	defer r.Close(ctx)
	boom := func(context.Context) error { panic("private panic") }
	if err := r.Call(ctx, "gate", "check", boom); !errors.Is(err, plugin.ErrPanic) {
		t.Fatal(err)
	}
	must(t, r.Call(ctx, "optional", "enrich", boom))
	release := make(chan struct{})
	v, err := plugin.Invoke(ctx, r, "optional", "slow", func(ctx context.Context) (string, error) {
		<-release
		return "late", nil
	})
	close(release)
	if v != "" || err != nil {
		t.Fatalf("late result %q %v", v, err)
	}
	v, err = plugin.Invoke(ctx, r, "optional", "enrich", func(ctx context.Context) (string, error) {
		if trace.SpanContextFromContext(ctx).TraceID() != parent.SpanContext().TraceID() {
			return "", errors.New("trace lost")
		}
		return "next turn", nil
	})
	if v != "next turn" || err != nil {
		t.Fatalf("did not continue: %q %v", v, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.Call(cancelled, "optional", "enrich", boom); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	found := false
	for _, span := range sdk.Recorder.Ended() {
		if span.Name() != "lamp.plugin.call" {
			continue
		}
		if strings.Contains(fmt.Sprint(span.Attributes(), span.Events(), span.Status()), "private") {
			t.Fatal("raw panic exposed")
		}
		if span.Parent().SpanID() == parent.SpanContext().SpanID() && strings.Contains(fmt.Sprint(span.Attributes()), "slow") {
			found = true
		}
	}
	if !found {
		t.Fatal("missing child span")
	}
	w := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	for _, line := range []string{
		`lamp_plugin_failures_total{hook="enrich",kind="bff_enricher",plugin_id="optional",reason="panic"} 1`,
		`lamp_plugin_failures_total{hook="slow",kind="bff_enricher",plugin_id="optional",reason="timeout"} 1`,
		`lamp_plugin_duration_ms_count{hook="enrich",kind="bff_enricher",plugin_id="optional"} 2`,
	} {
		if !strings.Contains(body, line) {
			t.Fatalf("missing %s", line)
		}
	}
}

func TestShutdownDrainsTimedOutHooksAndFencesCalls(t *testing.T) {
	ctx := t.Context()
	var log []string
	r := plugin.NewRegistry()
	must(t, r.Register(&component{Base: plugin.Base{Name: "x", Slot: plugin.SlotProvider}, log: &log}, nil))
	must(t, r.Start(ctx))
	release := make(chan struct{})
	started := make(chan struct{})
	call, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- r.Call(call, "x", "inference", func(context.Context) error { close(started); <-release; return nil })
	}()
	<-started
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	short, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.Close(short); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := r.Call(ctx, "x", "dispatch", func(context.Context) error { return nil }); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatal(err)
	}
	if len(log) != 2 {
		t.Fatal("premature close")
	}
	close(release)
	must(t, r.Close(ctx))
	if !slices.Equal(log, []string{"init x", "start x", "close x"}) {
		t.Fatal(log)
	}
}

func TestConcurrentIntrospectionAndCalls(t *testing.T) {
	ctx := t.Context()
	r := plugin.NewRegistry()
	var wg sync.WaitGroup
	var registered atomic.Int32
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := r.Register(plugin.Base{Name: "adapter", Slot: plugin.SlotProvider}, nil)
			if err == nil {
				registered.Add(1)
			} else if !errors.Is(err, plugin.ErrDuplicate) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if registered.Load() != 1 {
		t.Fatal(registered.Load())
	}
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Start(ctx); err != nil {
				t.Error(err)
				return
			}
			for range 8 {
				if r.List(ctx)[0].Health != "healthy" {
					t.Error("unexpected health")
				}
				if err := r.Call(ctx, "adapter", "request", func(context.Context) error { return nil }); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	must(t, r.Close(ctx))
}

type blockedClose struct {
	plugin.Base
	release  chan struct{}
	returned chan struct{}
}

func (p *blockedClose) Close(context.Context) error {
	defer close(p.returned)
	<-p.release
	return nil
}

func TestShutdownBudgetIncludesAnUncooperativeClose(t *testing.T) {
	ctx := t.Context()
	r := plugin.NewRegistry()
	p := &blockedClose{Base: plugin.Base{Name: "late", Slot: plugin.SlotBFFEnricher}, release: make(chan struct{}), returned: make(chan struct{})}
	must(t, r.Register(p, nil, plugin.WithHookTimeout("close", 100*time.Millisecond)))
	must(t, r.Start(ctx))
	limit, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := r.Close(limit)
	close(p.release)
	if !errors.Is(err, context.DeadlineExceeded) || limit.Err() != nil {
		t.Fatalf("close ignored hook timeout: %v", err)
	}
	select {
	case <-p.returned:
	case <-limit.Done():
		t.Fatal("close callback never drained")
	}
}

func TestConnectionLifetimeAndSynchronousErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := plugin.NewRegistry()
	must(t, r.Register(plugin.Base{Name: "stream", Slot: plugin.SlotProvider}, nil))
	must(t, r.Start(ctx))
	defer r.Close(t.Context())
	var opened context.Context
	must(t, r.Open(ctx, "stream", "connect", func(c context.Context) error { opened = c; return nil }))
	if opened.Err() != nil {
		t.Fatal("connection canceled when Open returned")
	}
	want := errors.New("provider unavailable")
	if err := r.CallSync(ctx, "stream", "borrow", func(context.Context) error { return want }); err != want {
		t.Fatal(err)
	}
	if err := r.CallSync(ctx, "stream", "borrow", func(context.Context) error { panic("private") }); !errors.Is(err, plugin.ErrPanic) {
		t.Fatal(err)
	}
	cancel()
	if !errors.Is(opened.Err(), context.Canceled) {
		t.Fatal("connection detached from caller")
	}
}
