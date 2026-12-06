package sse

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrDraining marks a service-initiated reconnect, independent of viewer expiry.
var ErrDraining = errors.New("service draining")

// DeadlineLimit shares the earliest verified stream deadline with transport
// middleware writing a final control frame after a stream handler returns.
type DeadlineLimit struct{ at atomic.Pointer[time.Time] }
type limitKey struct{}

func (l *DeadlineLimit) Bind(ctx context.Context) context.Context {
	return context.WithValue(ctx, limitKey{}, l)
}

// ObserveDeadline may only shorten the bound. It is also used by protocol
// adapters which own a context deadline instead of an SSE Lifetime.
func ObserveDeadline(ctx context.Context, deadline time.Time) {
	if deadline.IsZero() {
		return
	}
	l, ok := ctx.Value(limitKey{}).(*DeadlineLimit)
	if !ok {
		return
	}
	for {
		old := l.at.Load()
		if old != nil && !deadline.Before(*old) {
			return
		}
		if l.at.CompareAndSwap(old, &deadline) {
			return
		}
	}
}

func (l *DeadlineLimit) Clamp(until time.Time) time.Time {
	if d := l.at.Load(); d != nil && d.Before(until) {
		return *d
	}
	return until
}

// Lifetime owns the earliest verified deadline of a stream. Blocking reads and
// hydration workers inherit cancellation whenever the bound is reached.
type Lifetime struct {
	mu       sync.RWMutex
	ctx      context.Context
	cancel   context.CancelFunc
	deadline time.Time
	timer    *time.Timer
}

func NewLifetime(parent context.Context, deadline time.Time) *Lifetime {
	if outer, ok := parent.Deadline(); ok && (deadline.IsZero() || outer.Before(deadline)) {
		deadline = outer
	}
	if deadline.IsZero() {
		ctx, cancel := context.WithCancel(parent)
		return &Lifetime{ctx: ctx, cancel: cancel}
	}
	ObserveDeadline(parent, deadline)
	ctx, cancel := context.WithDeadline(parent, deadline)
	return &Lifetime{ctx: ctx, cancel: cancel, deadline: deadline}
}

func (l *Lifetime) Context() context.Context { return l.ctx }

func (l *Lifetime) Deadline() time.Time {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.deadline
}

func (l *Lifetime) Tighten(deadline time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if deadline.IsZero() || l.ctx.Err() != nil || (!l.deadline.IsZero() && !deadline.Before(l.deadline)) {
		return
	}
	ObserveDeadline(l.ctx, deadline)
	l.deadline = deadline
	remaining := time.Until(deadline)
	if remaining <= 0 {
		l.cancel()
	} else if l.timer == nil {
		l.timer = time.AfterFunc(remaining, l.cancel)
	} else {
		l.timer.Reset(remaining)
	}
}

func (l *Lifetime) Active() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.ctx.Err() == nil && (l.deadline.IsZero() || time.Now().Before(l.deadline))
}

func (l *Lifetime) WriteDeadline(limit time.Duration) time.Time {
	l.mu.RLock()
	defer l.mu.RUnlock()
	until := time.Now().Add(limit)
	if !l.deadline.IsZero() && l.deadline.Before(until) {
		return l.deadline
	}
	return until
}

func (l *Lifetime) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.timer != nil {
		l.timer.Stop()
	}
	l.cancel()
}
