package harness

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// WindowKey is also the singleflight key. SQL adapters authorize the entire key.
type WindowKey struct {
	Owner     api.Scope
	SessionID string
}

type WindowCache interface {
	Lookup(context.Context, WindowKey) (Window, bool, error)
	// PublishIfNewer performs an atomic head comparison and sets a positive TTL.
	PublishIfNewer(context.Context, WindowKey, Window, time.Duration) error
}

type ColdWindows interface {
	// Read returns the latest summary and the ordered canonical tail in one snapshot.
	Read(context.Context, WindowKey) (Window, error)
}

type pendingRead struct {
	done   chan struct{}
	window Window
	err    error
}

type RecallService struct {
	cache   WindowCache
	cold    ColdWindows
	ttl     time.Duration
	timeout time.Duration
	mu      sync.Mutex
	pending map[WindowKey]*pendingRead
}

func NewRecallService(cache WindowCache, cold ColdWindows, ttl, timeout time.Duration) (*RecallService, error) {
	if cache == nil || cold == nil || ttl <= 0 || timeout <= 0 {
		return nil, fmt.Errorf("%w: recall dependencies or duration", api.ErrInvalid)
	}
	return &RecallService{cache: cache, cold: cold, ttl: ttl, timeout: timeout, pending: make(map[WindowKey]*pendingRead)}, nil
}

func (r *RecallService) Recall(ctx context.Context, key WindowKey) (Window, error) {
	if err := key.Owner.Validate(); err != nil {
		return Window{}, err
	}
	if key.SessionID == "" {
		return Window{}, fmt.Errorf("%w: session ID", api.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return Window{}, err
	}
	if w, hit, err := r.cache.Lookup(ctx, key); err == nil && hit {
		return cloneWindow(w), nil
	}
	r.mu.Lock()
	p := r.pending[key]
	if p == nil {
		p = &pendingRead{done: make(chan struct{})}
		r.pending[key] = p
		go r.fill(context.WithoutCancel(ctx), key, p)
	}
	r.mu.Unlock()
	select {
	case <-ctx.Done():
		return Window{}, ctx.Err()
	case <-p.done:
		return cloneWindow(p.window), p.err
	}
}

func (r *RecallService) fill(parent context.Context, key WindowKey, p *pendingRead) {
	ctx, cancel := context.WithTimeout(parent, r.timeout)
	defer cancel()
	w, hit, err := r.cache.Lookup(ctx, key)
	if err != nil || !hit {
		w, err = r.cold.Read(ctx, key)
		if err == nil {
			_ = r.cache.PublishIfNewer(ctx, key, w, r.ttl)
		}
	}
	p.window, p.err = w, err
	r.mu.Lock()
	delete(r.pending, key)
	close(p.done)
	r.mu.Unlock()
}

func cloneEvent(e SessionEvent) SessionEvent {
	e.Media = append([]api.Attachment(nil), e.Media...)
	e.Tool = append(e.Tool[:0:0], e.Tool...)
	e.Call = e.Call.Clone()
	return e
}

func cloneWindow(w Window) Window {
	if w.Summary != nil {
		summary := cloneEvent(*w.Summary)
		w.Summary = &summary
	}
	events := make([]SessionEvent, len(w.Events))
	for i, e := range w.Events {
		events[i] = cloneEvent(e)
	}
	w.Events = events
	return w
}
