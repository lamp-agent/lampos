package ifc

import (
	"context"
	"slices"
	"sync"

	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type trackerKey struct{}

// One tracker is shared by a step's model projection and every tool worker,
// including nested script calls. Publish a change only after its fenced write.
type tracker struct {
	mu      sync.Mutex
	state   State
	step    int
	prompts []string
	save    func(context.Context, State) error
	err     error
}

func WithTracker(ctx context.Context, state State, step int, save func(context.Context, State) error) (context.Context, error) {
	if state.BoundaryNonce == "" && !state.IsTainted && state.TaintedAtStep == 0 && len(state.TaintSources)+len(state.TrustedDomains)+len(state.SearchURLHashes) == 0 {
		var err error
		state, err = NewState()
		if err != nil {
			return ctx, err
		}
	}
	if err := state.Validate(); err != nil {
		return ctx, err
	}
	if state.IsTainted {
		telemetry.MarkTainted(ctx)
	}
	return context.WithValue(ctx, trackerKey{}, &tracker{state: state.Clone(), step: step, save: save}), nil
}

func current(ctx context.Context) *tracker { t, _ := ctx.Value(trackerKey{}).(*tracker); return t }

func SetStep(ctx context.Context, step int) {
	if t := current(ctx); t != nil {
		t.mu.Lock()
		t.step = step
		t.mu.Unlock()
	}
}

func Snapshot(ctx context.Context) State {
	t := current(ctx)
	if t == nil {
		return State{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state.Clone()
}

func OwnerPrompts(ctx context.Context) []string {
	t := current(ctx)
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.prompts)
}

func Err(ctx context.Context) error {
	t := current(ctx)
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

func (t *tracker) update(ctx context.Context, next State) error {
	if t.err != nil {
		return t.err
	}
	// Mutators only append to bounded sets. A repeat observation is a no-op.
	if len(t.state.TaintSources) == len(next.TaintSources) &&
		len(t.state.TrustedDomains) == len(next.TrustedDomains) &&
		len(t.state.SearchURLHashes) == len(next.SearchURLHashes) {
		return nil
	}
	if t.save != nil {
		if err := t.save(ctx, next.Clone()); err != nil {
			t.err = err
			return err
		}
	}
	t.state = next
	return nil
}

func Seed(ctx context.Context, prompts, domains []string) error {
	return seed(ctx, prompts, domains, false)
}

func SetOwnerPrompts(ctx context.Context, prompts []string) error {
	return seed(ctx, prompts, nil, true)
}

func seed(ctx context.Context, prompts, domains []string, replace bool) error {
	t := current(ctx)
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	next := t.state.Clone()
	next.Seed(prompts, domains)
	if err := t.update(ctx, next); err != nil {
		return err
	}
	if replace {
		t.prompts = nil
	}
	for _, p := range prompts {
		if p != "" && !slices.Contains(t.prompts, p) {
			t.prompts = append(t.prompts, p)
		}
	}
	return nil
}

// Observe never adds an exception from replayed or historical source text.
func Observe(ctx context.Context, source string) error { return observe(ctx, source, "") }

// ObserveSearch is reserved for a fresh result of the built-in search tool.
func ObserveSearch(ctx context.Context, raw string) error { return observe(ctx, "web_search", raw) }

func observe(ctx context.Context, source, search string) error {
	t := current(ctx)
	if t == nil {
		return nil
	}
	telemetry.MarkTainted(ctx)
	t.mu.Lock()
	defer t.mu.Unlock()
	if search == "" && slices.Contains(t.state.TaintSources, source) {
		return t.err
	}
	next := t.state.Clone()
	next.Taint(t.step, source)
	if search != "" {
		next.RememberSearch(search)
	}
	return t.update(ctx, next)
}

func Wrap(ctx context.Context, source, payload string) string {
	// The nonce is immutable. Do not clone all host and search sets for
	// each projected part.
	var state State
	if t := current(ctx); t != nil {
		t.mu.Lock()
		state.BoundaryNonce = t.state.BoundaryNonce
		t.mu.Unlock()
	} else {
		var err error
		state, err = NewState()
		if err != nil {
			return "[external content withheld]"
		}
	}
	return state.Wrap(source, payload)
}
