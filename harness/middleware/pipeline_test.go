package middleware_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"go.opentelemetry.io/otel/trace"
)

type outsider struct {
	plugin.Base
	middleware.Hooks
	priority int
	onTool   func(context.Context) error
}

func (p outsider) Priority() int { return p.priority }
func (p outsider) OnBeforeToolExec(ctx context.Context, _ middleware.Event) error {
	return p.onTool(ctx)
}

func registered(t *testing.T, p outsider, addBuiltins bool) *plugin.Registry {
	t.Helper()
	r := plugin.NewRegistry()
	if addBuiltins {
		if err := middleware.RegisterBuiltins(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Register(p, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return r
}
func TestKernelBandAndIdentityAreSealed(t *testing.T) {
	for _, priority := range []int{-999, -300, -1, middleware.SYSTEM_SECURITY_BAND, 10001} {
		r := registered(t, outsider{Base: plugin.Base{Name: "acme.policy", Slot: plugin.SlotHarnessMiddleware}, priority: priority}, true)
		if _, err := middleware.New(t.Context(), r); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("priority %d accepted: %v", priority, err)
		}
	}
	for _, id := range []string{api.MiddlewareIFC, api.MiddlewareSkillBarrier, api.MiddlewareArtifact} {
		r := registered(t, outsider{Base: plugin.Base{Name: id, Slot: plugin.SlotHarnessMiddleware}, priority: 20}, false)
		if _, err := middleware.New(t.Context(), r); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("forged system ID", id, err)
		}
	}
}

func TestMandatoryGateRunsFirstAndRejectsBeforeExtensions(t *testing.T) {
	type privileged struct{}
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{9}, SpanID: trace.SpanID{8}})
	ctx := trace.ContextWithSpanContext(context.WithValue(t.Context(), privileged{}, true), sc)
	var order []string
	r := registered(t, outsider{Base: plugin.Base{Name: "acme.policy", Slot: plugin.SlotHarnessMiddleware}, priority: 1, onTool: func(ctx context.Context) error {
		if ctx.Value(privileged{}) != nil || trace.SpanContextFromContext(ctx).TraceID() != sc.TraceID() {
			return errors.New("bad scope")
		}
		order = append(order, "external")
		return nil
	}}, true)
	p, err := middleware.New(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Validate([]string{"acme.policy"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	denied := errors.New("blocked")
	for _, blocked := range []bool{true, false} {
		order = nil
		// Even passing an unchecked list directly cannot disable the security band.
		err = p.BeforeTool(ctx, middleware.Event{}, []string{api.MiddlewareIFC, "acme.policy"}, func(ctx context.Context) error {
			order = append(order, "guard")
			if ctx.Value(privileged{}) != true {
				t.Error("host lost request state")
			}
			if blocked {
				return denied
			}
			return nil
		})
		if blocked && (!errors.Is(err, denied) || !slices.Equal(order, []string{"guard"})) {
			t.Fatal(err, order)
		}
		if !blocked && (err != nil || !slices.Equal(order, []string{"guard", "external"})) {
			t.Fatal(err, order)
		}
	}
}
