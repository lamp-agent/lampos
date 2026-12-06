package engine

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func (h *DynamicHarness) initPlugins(ctx context.Context) error {
	r := h.cfg.Plugins
	if r == nil {
		r = plugin.NewRegistry()
		h.ownedPlugins = r
		if err := middleware.RegisterBuiltins(r); err != nil {
			return err
		}
		if h.cfg.ToolPacks == nil {
			if err := tools.RegisterBuiltins(r); err != nil {
				return err
			}
		}
		if err := r.Start(ctx); err != nil {
			return err
		}
	}
	var err error
	if h.cfg.ToolPacks == nil && len(r.Plugins(plugin.SlotToolAndPack)) != 0 {
		h.cfg.ToolPacks, err = tools.NewPacks(ctx, r)
		if err != nil {
			return err
		}
	}
	h.middleware, err = middleware.New(ctx, r)
	if err != nil {
		return err
	}
	if err = h.middleware.Validate(h.cfg.Primary.disabledMiddleware); err != nil {
		return err
	}
	return h.middleware.Validate(h.cfg.Worker.disabledMiddleware)
}

func (h *DynamicHarness) closePlugins() {
	if h.ownedPlugins != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = h.ownedPlugins.Close(ctx)
	}
}

// A few unit fixtures exercise individual kernel primitives directly without
// running a scheduler. They still use every gate with the same closed policy.
var primitiveChain = sync.OnceValue(func() *middleware.Pipeline {
	h := &DynamicHarness{}
	if err := h.initPlugins(context.Background()); err != nil {
		panic(err)
	}
	return h.middleware
})

func (h *DynamicHarness) chain() *middleware.Pipeline {
	if h.middleware != nil {
		return h.middleware
	}
	return primitiveChain()
}

func mergeDisabled(parent, requested []string) []string {
	ids := slices.Concat(parent, requested)
	slices.Sort(ids)
	return slices.Compact(ids)
}

func (p HarnessProfile) enabled(id string) bool {
	return !slices.Contains(p.disabledMiddleware, id)
}

type modelStepKey struct{}

func hookEvent(ctx context.Context, s harness.Session) middleware.Event {
	step, _ := ctx.Value(modelStepKey{}).(int)
	return middleware.Event{AgentID: s.AgentID, RunID: harness.ToolRunID(ctx), Step: max(step, 1)}
}

func (h *DynamicHarness) afterModel(ctx context.Context, s harness.Session, p HarnessProfile, calls int) error {
	e := hookEvent(ctx, s)
	e.ToolCalls = calls
	return h.chain().AfterModel(ctx, e, p.disabledMiddleware)
}

// A notification after a tool receipt or a committed terminal transition
// cannot convert the result into a retry. The registry still records faults.
func (h *DynamicHarness) afterTool(ctx context.Context, s harness.Session, p HarnessProfile, name string) {
	e := hookEvent(ctx, s)
	e.ToolName = name
	_ = h.chain().AfterTool(ctx, e, p.disabledMiddleware)
}

func (h *DynamicHarness) complete(ctx context.Context, s harness.Session, p HarnessProfile, status string, step int) {
	e := hookEvent(ctx, s)
	e.Status = status
	e.Step = step
	_ = h.chain().Complete(ctx, e, p.disabledMiddleware)
}
