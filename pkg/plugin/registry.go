package plugin

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

type state int

const (
	collecting state = iota
	starting
	running
	draining
	closed
)

// Registry snapshots metadata when registered and freezes membership on Start.
// No plugin code runs under the membership lock. Live replacements use a new
// registry, allowing outstanding calls on the previous revision to drain.
type Registry struct {
	mu           sync.RWMutex
	entries      map[string]*entry
	order        []*entry
	state        state
	ready, done  chan struct{}
	closeTimeout chan struct{}
	inflight     sync.WaitGroup
	closeErr     error
}

func NewRegistry() *Registry { return &Registry{} }

func (r *Registry) Register(p Plugin, cfg json.RawMessage, opts ...Option) error {
	r.mu.RLock()
	frozen := r.state != collecting
	r.mu.RUnlock()
	if frozen {
		return ErrUnavailable
	}
	e, err := prepare(p, cfg, opts)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != collecting {
		return ErrUnavailable
	}
	if r.entries == nil {
		r.entries = make(map[string]*entry)
	}
	if r.entries[e.desc.ID] != nil {
		return fmt.Errorf("%w: %s", ErrDuplicate, e.desc.ID)
	}
	r.entries[e.desc.ID] = e
	r.order = append(r.order, e)
	return nil
}

func (r *Registry) Lookup(id string) (Plugin, bool) {
	return r.lookup(id, "")
}

// LookupKind uses frozen slot metadata without re-invoking plugin code.
func (r *Registry) LookupKind(id string, kind Kind) (Plugin, bool) {
	if kind == "" {
		return nil, false
	}
	return r.lookup(id, kind)
}

func (r *Registry) lookup(id string, kind Kind) (Plugin, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e := r.entries[id]
	if e == nil || (kind != "" && e.desc.Kind != kind) {
		return nil, false
	}
	return e.impl, true
}

// Plugins returns a snapshot in registration order before Start and dependency
// order afterwards. Use Call or Invoke for execution, including typed plugins.
func (r *Registry) Plugins(kind Kind) []Plugin {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []Plugin
	for _, e := range r.order {
		if e.desc.Kind == kind {
			out = append(out, e.impl)
		}
	}
	return out
}

// dependencyOrder validates the entire graph before the first Init. Sorting
// roots and dependencies makes startup independent of Go map iteration.
func (r *Registry) dependencyOrder() ([]*entry, error) {
	sorted := slices.Clone(r.order)
	slices.SortFunc(sorted, func(a, b *entry) int { return cmp.Compare(a.desc.ID, b.desc.ID) })
	visited := make(map[string]bool, len(sorted))
	order := make([]*entry, 0, len(sorted))
	var visit func(string) error
	visit = func(id string) error {
		if done, ok := visited[id]; ok {
			if !done {
				return fmt.Errorf("%w: dependency cycle at %s", ErrInvalid, id)
			}
			return nil
		}
		e := r.entries[id]
		if e == nil {
			return fmt.Errorf("%w: missing dependency %s", ErrInvalid, id)
		}
		visited[id] = false
		for _, dep := range e.desc.Dependencies {
			if err := visit(dep); err != nil {
				return err
			}
		}
		visited[id] = true
		order = append(order, e)
		return nil
	}
	for _, e := range sorted {
		if err := visit(e.desc.ID); err != nil {
			return nil, err
		}
	}
	return order, nil
}

func (r *Registry) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	switch r.state {
	case running:
		r.mu.Unlock()
		return nil
	case starting:
		ready := r.ready
		r.mu.Unlock()
		select {
		case <-ready:
			return r.Start(ctx)
		case <-ctx.Done():
			return ctx.Err()
		}
	case collecting:
	default:
		r.mu.Unlock()
		return ErrUnavailable
	}
	order, err := r.dependencyOrder()
	if err != nil {
		r.mu.Unlock()
		return err
	}
	r.order, r.state, r.ready = order, starting, make(chan struct{})
	r.mu.Unlock()
	defer close(r.ready)
	for i, e := range order {
		hook := "init"
		err = r.lifecycle(ctx, e, hook, func(ctx context.Context) error {
			return e.impl.Init(ctx, HostContext{Config: slices.Clone(e.config)})
		})
		if err == nil {
			hook = "start"
			err = r.lifecycle(ctx, e, hook, e.impl.Start)
		}
		if err != nil {
			// A failing Init may already own resources. Wait for any timed-out
			// callback before closing it or any dependency it might still use.
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(5*time.Second, e.budget(hook)))
			defer cancel()
			r.mu.Lock()
			r.drainLocked(cleanup, order[:i+1])
			r.mu.Unlock()
			return errors.Join(fmt.Errorf("start plugin %s: %w", e.desc.ID, err), r.Close(cleanup))
		}
	}
	r.mu.Lock()
	r.state = running
	r.mu.Unlock()
	return nil
}

// Close stops admission before waiting for calls. A caller's deadline limits
// its wait, never permitting concurrent use and teardown of plugin state.
func (r *Registry) Close(ctx context.Context) error {
	r.mu.Lock()
	switch r.state {
	case collecting:
		r.state = closed
		r.mu.Unlock()
		return nil
	case starting:
		ready := r.ready
		r.mu.Unlock()
		select {
		case <-ready:
			return r.Close(ctx)
		case <-ctx.Done():
			return ctx.Err()
		}
	case running:
		r.drainLocked(ctx, r.order)
	case closed:
		err := r.closeErr
		r.mu.Unlock()
		return err
	}
	done, timeout := r.done, r.closeTimeout
	r.mu.Unlock()
	select {
	case <-done:
		return r.closeErr
	case <-timeout:
		return context.DeadlineExceeded
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Registry) drainLocked(ctx context.Context, order []*entry) {
	r.state, r.done, r.closeTimeout = draining, make(chan struct{}), make(chan struct{})
	go func() {
		r.inflight.Wait()
		var errs []error
		var timeout sync.Once
		for _, e := range slices.Backward(order) {
			if err := r.lifecycle(context.WithoutCancel(ctx), e, "close", e.impl.Close); err != nil {
				errs = append(errs, fmt.Errorf("close plugin %s: %w", e.desc.ID, err))
				// Wake existing waiters even if the plugin ignores cancellation.
				// Cleanup continues in order after the callback relinquishes state.
				if errors.Is(err, context.DeadlineExceeded) {
					timeout.Do(func() { close(r.closeTimeout) })
				}
			}
			r.inflight.Wait()
		}
		r.mu.Lock()
		r.closeErr, r.state = errors.Join(errs...), closed
		close(r.done)
		r.mu.Unlock()
	}()
}

// Describe returns a detached catalog without invoking health checks.
func (r *Registry) Describe() []Descriptor {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Descriptor, len(r.order))
	for i, e := range r.order {
		d := e.desc
		d.ConfigSchema = slices.Clone(d.ConfigSchema)
		d.Dependencies = slices.Clone(d.Dependencies)
		d.Health = [...]string{"registered", "starting", "started", "draining", "closed"}[r.state]
		out[i] = d
	}
	return out
}

// List runs bounded live checks. Diagnostics never include plugin errors,
// instance configuration, or values from the authenticated request.
func (r *Registry) List(ctx context.Context) []Descriptor {
	ds := r.Describe()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var checks sync.WaitGroup
	for i, d := range ds {
		if d.Health != "started" {
			continue
		}
		checks.Add(1)
		go func() {
			defer checks.Done()
			p, _ := r.Lookup(d.ID)
			ds[i].Health = "unhealthy"
			if _, err := r.call(ctx, d.ID, "health", p.HealthCheck, isolated, true); err == nil {
				ds[i].Health = "healthy"
			}
		}()
	}
	checks.Wait()
	return ds
}
