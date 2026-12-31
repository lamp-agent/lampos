package providers

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/fault"
)

const (
	routeSampleLimit    = 32
	routeKeyLimit       = 1024
	routeSampleLifetime = time.Minute
)

// A worker keeps no request content, user IDs or endpoint addresses. The
// fixed ring of tenant/role keys prevents unbounded growth during churn.
type routeKey struct {
	tenant string
	role   Role
}

type routeSample struct {
	at  time.Time
	bad bool
}

type routeWindow struct {
	samples [routeSampleLimit]routeSample
	next    int
}

type routeHistory struct {
	mu      sync.RWMutex
	windows map[routeKey]*routeWindow
	keys    []routeKey
	next    int
	now     func() time.Time
}

func (h *routeHistory) clock() time.Time {
	if h.now != nil {
		return h.now()
	}
	return time.Now()
}

func routeSampleKey(ctx context.Context, role Role) (routeKey, bool) {
	if role != DotChat && role != Frontier && role != Economy {
		return routeKey{}, false
	}
	c, ok := traffic.FromContext(ctx)
	if ok && c.Class != traffic.Live {
		return routeKey{}, false
	}
	return routeKey{tenant: c.TenantID, role: role}, true
}

// RecordOutcome supplies a preclassified observation for Select calls made
// without a tenant. Production streams use their authenticated compartment.
func (r *Router) RecordOutcome(role Role, ttft time.Duration, err error) {
	r.recordRoute(context.Background(), role, ttft, err != nil)
}

func (r *Router) recordRoute(ctx context.Context, role Role, ttft time.Duration, failed bool) {
	k, ok := routeSampleKey(ctx, role)
	if r == nil || !ok {
		return
	}
	h := &r.health
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.windows == nil {
		h.windows = make(map[routeKey]*routeWindow)
	}
	w := h.windows[k]
	if w == nil {
		if len(h.keys) == routeKeyLimit {
			delete(h.windows, h.keys[h.next])
			h.keys[h.next] = k
			h.next = (h.next + 1) % routeKeyLimit
		} else {
			h.keys = append(h.keys, k)
		}
		w = new(routeWindow)
		h.windows[k] = w
	}
	limit := r.config.SlowFirstToken
	w.samples[w.next] = routeSample{at: h.clock(), bad: failed || limit > 0 && ttft > limit}
	w.next = (w.next + 1) % len(w.samples)
}

func (r *Router) routeDegraded(ctx context.Context, role Role) bool {
	k, ok := routeSampleKey(ctx, role)
	if r == nil || !ok {
		return false
	}
	h := &r.health
	h.mu.RLock()
	defer h.mu.RUnlock()
	w := h.windows[k]
	if w == nil {
		return false
	}
	cutoff := h.clock().Add(-routeSampleLifetime)
	var n, bad int
	for _, item := range w.samples {
		if item.at.IsZero() || !item.at.After(cutoff) {
			continue
		}
		n++
		if item.bad {
			bad++
		}
	}
	return n >= 4 && bad*2 >= n
}

type routeMonitorKey struct{}

// Monitor attaches the router only to the selected model step. Keeping the
// actual provider intact preserves its pricing and prompt reservation methods.
func (r *Router) Monitor(ctx context.Context, decision RoutingDecision) context.Context {
	ctx = WithSelectedRoute(ctx, decision)
	if c, ok := traffic.FromContext(ctx); r == nil || !ok || c.Class != traffic.Live {
		return ctx
	}
	return context.WithValue(ctx, routeMonitorKey{}, r)
}

// StreamSelected observes one logical provider call after admission and
// before settlement. Physical retries remain inside the provider. Output or
// usage is never replayed, regardless of the resulting health observation.
func StreamSelected(ctx context.Context, model ChatProvider, req ChatRequest, emit func(ChatDelta) error) error {
	r, _ := ctx.Value(routeMonitorKey{}).(*Router)
	role, _ := ctx.Value(selectedRouteKey{}).(Role)
	if r == nil || emit == nil {
		return model.Stream(ctx, req, emit)
	}
	start := time.Now()
	var ttft time.Duration
	var consumerFailed bool
	err := model.Stream(ctx, req, func(d ChatDelta) error {
		if ttft == 0 && d.HasToken() {
			ttft = time.Since(start)
		}
		e := emit(d)
		consumerFailed = consumerFailed || e != nil
		return e
	})
	if !consumerFailed && ctx.Err() == nil && !errors.Is(err, context.Canceled) {
		switch {
		case err == nil && ttft > 0:
			r.recordRoute(ctx, role, ttft, false)
		case err != nil && fault.CanRetry(fault.Transport(err)):
			r.recordRoute(ctx, role, ttft, true)
		}
	}
	return err
}
