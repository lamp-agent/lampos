// Package middleware implements the ordered, per-run cognitive hooks. The host
// retains all continuations, dispatch grants and mutable state. An external
// hook can report a failure, but cannot replace the kernel's next operation.
package middleware

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"go.opentelemetry.io/otel/trace"
)

// SYSTEM_SECURITY_BAND and all smaller priorities are reserved. Equal user
// priorities sort by stable ID. Exit hooks unwind the ordering.
const SYSTEM_SECURITY_BAND = 0

// Event contains only immutable metadata. No prompts, tool payloads, execution
// handles, session writers, passports or quota state cross the extension API.
type Event struct {
	AgentID, RunID, ToolName, Status string
	Step, ToolCalls                  int
	kernel                           capabilities
}

type HarnessMiddleware interface {
	plugin.Plugin
	Priority() int
	OnBeforeContextBuild(context.Context, Event) error
	OnAfterModelTurn(context.Context, Event) error
	OnBeforeToolExec(context.Context, Event) error
	OnAfterToolExec(context.Context, Event) error
	OnRunComplete(context.Context, Event) error
}

// ContextEnricher can contribute data while building a turn. The kernel
// bounds the aggregate, wraps it in an IFC boundary and assigns its provenance.
// A failed or timed-out callback publishes nothing.
type ContextEnricher interface {
	HarnessMiddleware
	ContextData(context.Context, Event) (string, error)
}

// Hooks supplies no-op callbacks and a default user priority for selective overrides.
type Hooks struct{}

func (Hooks) Priority() int                                     { return 500 }
func (Hooks) OnBeforeContextBuild(context.Context, Event) error { return nil }
func (Hooks) OnAfterModelTurn(context.Context, Event) error     { return nil }
func (Hooks) OnBeforeToolExec(context.Context, Event) error     { return nil }
func (Hooks) OnAfterToolExec(context.Context, Event) error      { return nil }
func (Hooks) OnRunComplete(context.Context, Event) error        { return nil }

type member struct {
	id       string
	priority int
	m        HarnessMiddleware
	builtin  bool
	optional bool
}

type Pipeline struct {
	registry *plugin.Registry
	order    []member
	byID     map[string]member
}

// New freezes the middleware order after plugin startup. A forged ID or a
// wrapper embedding a kernel plugin never gains the built-in's capabilities.
func New(ctx context.Context, r *plugin.Registry) (*Pipeline, error) {
	p := &Pipeline{registry: r, byID: make(map[string]member)}
	required := make(map[string]HarnessMiddleware)
	for _, m := range builtins() {
		required[m.ID()] = m
	}
	for _, d := range r.Describe() {
		if d.Kind != plugin.SlotHarnessMiddleware {
			continue
		}
		raw, ok := r.Lookup(d.ID)
		m, typed := raw.(HarnessMiddleware)
		if !ok || !typed {
			return nil, fmt.Errorf("%w: %q does not implement HarnessMiddleware", api.ErrInvalid, d.ID)
		}
		expected, builtin := required[d.ID]
		if builtin && reflect.TypeOf(m) != reflect.TypeOf(expected) {
			return nil, fmt.Errorf("%w: reserved middleware %q", api.ErrForbidden, d.ID)
		}
		priority, err := plugin.Invoke(ctx, r, d.ID, "priority", func(context.Context) (int, error) { return m.Priority(), nil })
		if err != nil {
			return nil, err
		}
		if !builtin && (priority <= SYSTEM_SECURITY_BAND || priority > 10000) || builtin && priority != expected.Priority() {
			return nil, fmt.Errorf("%w: invalid middleware priority for %q", api.ErrForbidden, d.ID)
		}
		optional := builtin && priority > SYSTEM_SECURITY_BAND || !builtin && d.FailurePolicy == string(plugin.FailOpen)
		e := member{d.ID, priority, m, builtin, optional}
		p.order = append(p.order, e)
		p.byID[d.ID] = e
		delete(required, d.ID)
	}
	if len(required) != 0 {
		return nil, fmt.Errorf("%w: incomplete kernel middleware", api.ErrForbidden)
	}
	slices.SortFunc(p.order, func(a, b member) int {
		if n := cmp.Compare(a.priority, b.priority); n != 0 {
			return n
		}
		return cmp.Compare(a.id, b.id)
	})
	return p, nil
}

func (p *Pipeline) Validate(ids []string) error {
	if err := api.ValidateDisabledMiddleware(ids); err != nil {
		return err
	}
	for _, id := range ids {
		if m, ok := p.byID[id]; !ok {
			return fmt.Errorf("%w: unknown middleware %q", api.ErrInvalid, id)
		} else if !m.optional {
			return fmt.Errorf("%w: required middleware %q", api.ErrForbidden, id)
		}
	}
	return nil
}

// Isolate even the context value namespace (including the live IFC tracker).
// Keep cancellation, deadlines and W3C trace ancestry without exposing a parent
// span handle that a hook could end or annotate.
type scope struct{ context.Context }

func (scope) Value(any) any { return nil }

type hook func(HarnessMiddleware, context.Context, Event) error

func (p *Pipeline) notify(ctx context.Context, e Event, disabled []string, name string, fn hook, reverse bool) error {
	var external context.Context
	owner, _ := traffic.FromContext(ctx)
	remaining := 8 << 10
	for pos := range p.order {
		i := pos
		if reverse {
			i = len(p.order) - 1 - i
		}
		m := p.order[i]
		if m.builtin {
			// Only the context-building band participates in the ordinary observer
			// loop. The three kernel guards operate at their exact dispatch boundaries.
			if m.priority <= SYSTEM_SECURITY_BAND || e.kernel.build == nil || slices.Contains(disabled, m.id) {
				continue
			}
			if err := p.registry.CallSync(ctx, m.id, name, func(c context.Context) error { return fn(m.m, c, e) }); err != nil {
				return err
			}
			continue
		}
		// Operator plugins may own clients or credentials. Only built-in kernel
		// middleware participates in a shadow invocation.
		if owner.Class == traffic.DrillShadow || m.optional && slices.Contains(disabled, m.id) {
			continue
		}
		if external == nil {
			external = trace.ContextWithSpanContext(scope{ctx}, trace.SpanContextFromContext(ctx))
		}
		event := e
		event.kernel = capabilities{}
		enricher, hasData := m.m.(ContextEnricher)
		collect := hasData && e.kernel.build != nil && e.kernel.build.Data != nil && remaining > 0
		data, err := plugin.Invoke(external, p.registry, m.id, name, func(c context.Context) (string, error) {
			if err := fn(m.m, c, event); err != nil || !collect {
				return "", err
			}
			value, err := enricher.ContextData(c, event)
			if err != nil {
				return "", err
			}
			if len(value) > 2<<10 || !utf8.ValidString(value) {
				return "", api.ErrInvalid
			}
			return value, nil
		})
		if err != nil {
			// An extension cannot request a lease retry by returning a kernel sentinel,
			// or inject its own error body into a subsequent tool result.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%w: middleware hook %s failed", plugin.ErrUnavailable, name)
		}
		if data != "" && len(data) <= remaining {
			e.kernel.build.Data(data)
			remaining -= len(data)
		}
	}
	return nil
}

// ContextBuild contains synchronous kernel continuations. External hooks receive
// only the Event and cannot retain or execute these callbacks.
type ContextBuild struct {
	Recall, PinTail, Speculate func(context.Context) error
	Data                       func(string)
}

func (p *Pipeline) BeforeContext(ctx context.Context, e Event, disabled []string, build ContextBuild) error {
	e.kernel.build = &build
	return p.notify(ctx, e, disabled, "before_context_build", HarnessMiddleware.OnBeforeContextBuild, false)
}
func (p *Pipeline) AfterModel(ctx context.Context, e Event, disabled []string) error {
	return p.notify(ctx, e, disabled, "after_model_turn", HarnessMiddleware.OnAfterModelTurn, true)
}
func (p *Pipeline) BeforeTool(ctx context.Context, e Event, disabled []string, check func(context.Context) error) error {
	e.kernel.run = check
	if err := p.builtin(ctx, api.MiddlewareIFC, "before_tool_exec", HarnessMiddleware.OnBeforeToolExec, e); err != nil {
		return err
	}
	return p.notify(ctx, e, disabled, "before_tool_exec", HarnessMiddleware.OnBeforeToolExec, false)
}
func (p *Pipeline) AfterTool(ctx context.Context, e Event, disabled []string) error {
	return p.notify(ctx, e, disabled, "after_tool_exec", HarnessMiddleware.OnAfterToolExec, true)
}
func (p *Pipeline) Complete(ctx context.Context, e Event, disabled []string) error {
	return p.notify(ctx, e, disabled, "run_complete", HarnessMiddleware.OnRunComplete, true)
}
