package providers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

func routeTenant(t *testing.T, tenant, user string) context.Context {
	t.Helper()
	comp, err := traffic.ForOwner(tenant, user)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

func TestRouteHealthHonorsScopePinsAndExpiry(t *testing.T) {
	r := NewRouter(RouterConfig{Enabled: true}, nil)
	now := time.Unix(12345, 0)
	r.health.now = func() time.Time { return now }
	a := routeTenant(t, "team-a", "alex")
	b := routeTenant(t, "team-b", "alex")
	drill := routeTenant(t, "drill_a", "drill_alex")
	req := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "请设计并发事务架构并排查死锁"}}}}}
	first := RoutingDecision{TierFrontier, "complexity"}
	assert := func(ctx context.Context, q RoutingInput, want RoutingDecision) {
		t.Helper()
		got, err := r.SelectContext(ctx, req, q)
		if err != nil || got != want {
			t.Fatalf("routing input %+v got %+v want %+v err %v", q, got, want, err)
		}
	}
	failing := scriptedStream{stream: func(context.Context, func(ChatDelta) error) error { return io.ErrUnexpectedEOF }}
	observe := func(ctx context.Context) {
		t.Helper()
		if err := StreamSelected(r.Monitor(ctx, first), failing, req, func(ChatDelta) error { return nil }); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
	}
	for range 5 {
		observe(drill)
	}
	if len(r.health.windows) != 0 {
		t.Fatal("shadow traffic touched live routing history")
	}
	for range 3 {
		observe(a)
	}
	assert(a, RoutingInput{}, first)
	observe(a)
	assert(a, RoutingInput{}, RoutingDecision{TierStandard, "telemetry_failover"})
	pin := RoutingDecision{TierStandard, "telemetry_failover"}
	escalate := RoutingInput{Pinned: pin, ToolFailures: 2}
	assert(a, escalate, pin)
	assert(b, escalate, RoutingDecision{TierFrontier, "tool_failures"})
	assert(a, RoutingInput{Pinned: first}, first)
	assert(a, RoutingInput{Override: TierFrontier}, RoutingDecision{TierFrontier, "override"})
	assert(a, RoutingInput{BudgetPressure: true}, RoutingDecision{TierEconomy, "budget"})
	assert(a, RoutingInput{Defcon: 2}, RoutingDecision{TierEconomy, "defcon"})
	assert(b, RoutingInput{}, first)
	assert(drill, RoutingInput{}, first)
	now = now.Add(routeSampleLifetime)
	assert(a, RoutingInput{}, first)
	assert(a, escalate, RoutingDecision{TierFrontier, "tool_failures"})
	for range 4 {
		r.recordRoute(a, DotChat, 0, true)
	}
	simple := RoutingDecision{TierEconomy, "simple"}
	assert(a, RoutingInput{Pinned: simple, ToolFailures: 2}, simple)
}

func TestRouteHealthCountsOnlyProviderResults(t *testing.T) {
	r := NewRouter(RouterConfig{Enabled: true}, nil)
	scope := routeTenant(t, "shop", "alex")
	ctx := r.Monitor(scope, RoutingDecision{TierEconomy, "simple"})
	count := 0
	for range 5 {
		for _, failure := range []error{api.ErrForbidden, api.ErrQuotaExceeded, api.ErrInvalid, context.Canceled} {
			model := scriptedStream{stream: func(context.Context, func(ChatDelta) error) error { return failure }}
			err := StreamSelected(ctx, model, ChatRequest{}, func(ChatDelta) error { return nil })
			if !errors.Is(err, failure) {
				t.Fatal(err)
			}
		}
		model := scriptedStream{stream: func(_ context.Context, send func(ChatDelta) error) error {
			return send(ChatDelta{Text: "delta"})
		}}
		if err := StreamSelected(ctx, model, ChatRequest{}, func(ChatDelta) error { count++; return io.EOF }); !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		child, cancel := context.WithCancel(ctx)
		if err := StreamSelected(child, model, ChatRequest{}, func(ChatDelta) error { cancel(); return nil }); err != nil {
			t.Fatal(err)
		}
		cancel()
	}
	if count != 5 || len(r.health.windows) != 0 {
		t.Fatal("downstream, quota or caller failures polluted health")
	}
	// A partial response is an upstream failure for a future turn only.
	// Its text and usage are each delivered once.
	n, frames := 0, 0
	model := scriptedStream{stream: func(_ context.Context, send func(ChatDelta) error) error {
		n++
		if err := send(ChatDelta{Usage: &Usage{InputTokens: 7}}); err != nil {
			return err
		}
		if err := send(ChatDelta{Text: "partial"}); err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	}}
	for range 4 {
		if err := StreamSelected(ctx, model, ChatRequest{}, func(ChatDelta) error { frames++; return nil }); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
	}
	req := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "hello"}}}}}
	decision, err := r.SelectContext(ctx, req, RoutingInput{})
	if err != nil || n != 4 || frames != 8 || decision != (RoutingDecision{TierStandard, "telemetry_failover"}) {
		t.Fatal(decision, n, frames, err)
	}
}

func TestRouteHealthWindowBoundsAndSlowCalls(t *testing.T) {
	c := config()
	c.SmartRouting.SlowFirstToken = -1
	if _, err := NewRegistry(c); err == nil {
		t.Fatal("negative latency ceiling accepted")
	}
	r := NewRouter(RouterConfig{SlowFirstToken: time.Second}, nil)
	for _, ttft := range []time.Duration{time.Second, 2 * time.Second, 2 * time.Second, time.Millisecond} {
		r.RecordOutcome(Frontier, ttft, nil)
	}
	if !r.routeDegraded(t.Context(), Frontier) {
		t.Fatal("two of four slow calls were ignored")
	}
	for range routeSampleLimit {
		r.RecordOutcome(Frontier, 2*time.Millisecond, nil)
	}
	if r.routeDegraded(t.Context(), Frontier) {
		t.Fatal("recovered role stayed degraded")
	}
	// A deployment without an explicit latency ceiling uses errors only.
	defaults := NewRouter(RouterConfig{}, nil)
	for range 4 {
		defaults.RecordOutcome(Frontier, time.Minute, nil)
	}
	if defaults.routeDegraded(t.Context(), Frontier) {
		t.Fatal("unexpected default latency cutoff")
	}
	var group sync.WaitGroup
	for worker := range 4 {
		scopes := make([]context.Context, routeKeyLimit/2)
		for i := range scopes {
			scopes[i] = routeTenant(t, fmt.Sprintf("team-%d-%d", worker, i), "user")
		}
		group.Add(1)
		go func() {
			defer group.Done()
			for _, ctx := range scopes {
				r.recordRoute(ctx, DotChat, time.Second, false)
				r.routeDegraded(ctx, DotChat)
			}
		}()
	}
	group.Wait()
	if len(r.health.keys) != routeKeyLimit || len(r.health.windows) != routeKeyLimit {
		t.Fatal("routing history not bounded")
	}
}
