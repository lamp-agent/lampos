package middleware

import (
	"context"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
)

type capabilities struct {
	build   *ContextBuild
	run     func(context.Context) error
	calls   []providers.ToolCall
	barrier *bool
}
type builtin struct {
	plugin.Base
	Hooks
}
type TaintIFCMiddleware struct{ builtin }
type SkillTwoPhaseBarrierMiddleware struct{ builtin }
type ArtifactOffloadMiddleware struct{ builtin }
type MemoryRecallMiddleware struct{ builtin }
type TailPinPlanAndCanvasMiddleware struct{ builtin }
type SpeculativeCacheMiddleware struct{ builtin }

func (TaintIFCMiddleware) Priority() int             { return -300 }
func (SkillTwoPhaseBarrierMiddleware) Priority() int { return -200 }
func (ArtifactOffloadMiddleware) Priority() int      { return -100 }
func (MemoryRecallMiddleware) Priority() int         { return 100 }
func (TailPinPlanAndCanvasMiddleware) Priority() int { return 200 }
func (SpeculativeCacheMiddleware) Priority() int     { return 300 }

func builtins() []HarnessMiddleware {
	base := func(id string) builtin {
		return builtin{Base: plugin.Base{Name: id, Slot: plugin.SlotHarnessMiddleware}}
	}
	return []HarnessMiddleware{
		TaintIFCMiddleware{base(api.MiddlewareIFC)},
		SkillTwoPhaseBarrierMiddleware{base(api.MiddlewareSkillBarrier)},
		ArtifactOffloadMiddleware{base(api.MiddlewareArtifact)},
		MemoryRecallMiddleware{base(api.MiddlewareMemory)},
		TailPinPlanAndCanvasMiddleware{base(api.MiddlewareTail)},
		SpeculativeCacheMiddleware{base(api.MiddlewareSpeculation)},
	}
}

func RegisterBuiltins(r *plugin.Registry) error {
	for _, m := range builtins() {
		if err := r.Register(m, nil, plugin.WithFailurePolicy(plugin.FailClosed)); err != nil {
			return err
		}
	}
	return nil
}

func (TaintIFCMiddleware) OnBeforeToolExec(ctx context.Context, e Event) error {
	if e.kernel.run == nil {
		return api.ErrForbidden
	}
	return e.kernel.run(ctx)
}

func (SkillTwoPhaseBarrierMiddleware) OnBeforeToolExec(_ context.Context, e Event) error {
	if e.kernel.barrier == nil {
		return api.ErrForbidden
	}
	*e.kernel.barrier = slices.ContainsFunc(e.kernel.calls, func(c providers.ToolCall) bool { return c.Name == "load_skills" })
	return nil
}

func (ArtifactOffloadMiddleware) OnAfterToolExec(ctx context.Context, e Event) error {
	if e.kernel.run == nil {
		return api.ErrForbidden
	}
	return e.kernel.run(ctx)
}

func (MemoryRecallMiddleware) OnBeforeContextBuild(ctx context.Context, e Event) error {
	if b := e.kernel.build; b != nil && b.Recall != nil {
		return b.Recall(ctx)
	}
	return nil
}
func (TailPinPlanAndCanvasMiddleware) OnBeforeContextBuild(ctx context.Context, e Event) error {
	if b := e.kernel.build; b != nil && b.PinTail != nil {
		return b.PinTail(ctx)
	}
	return nil
}
func (SpeculativeCacheMiddleware) OnBeforeContextBuild(ctx context.Context, e Event) error {
	if b := e.kernel.build; b != nil && b.Speculate != nil {
		return b.Speculate(ctx)
	}
	return nil
}

func (p *Pipeline) builtin(ctx context.Context, id, name string, fn hook, e Event) error {
	m, ok := p.byID[id]
	if !ok || !m.builtin {
		return fmt.Errorf("%w: missing kernel hook %q", api.ErrForbidden, id)
	}
	completed := false
	err := p.registry.CallSync(ctx, id, name, func(c context.Context) error {
		err := fn(m.m, c, e)
		completed = err == nil
		return err
	})
	if err == nil && !completed {
		return api.ErrForbidden
	}
	return err
}

// SkillBarrier runs on the original batch, including on a resumed lease.
func (p *Pipeline) SkillBarrier(ctx context.Context, calls []providers.ToolCall) (bool, error) {
	var barrier bool
	e := Event{kernel: capabilities{calls: calls, barrier: &barrier}}
	err := p.builtin(ctx, api.MiddlewareSkillBarrier, "before_tool_exec", HarnessMiddleware.OnBeforeToolExec, e)
	return barrier, err
}

func (p *Pipeline) Offload(ctx context.Context, fn func(context.Context) error) error {
	return p.builtin(ctx, api.MiddlewareArtifact, "after_tool_exec", HarnessMiddleware.OnAfterToolExec, Event{kernel: capabilities{run: fn}})
}
