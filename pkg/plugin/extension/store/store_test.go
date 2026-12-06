package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

func example(id, source string) extension.Manifest {
	return extension.Manifest{ID: id, Version: "1.0.0", Triggers: []extension.Trigger{{Source: source, Transform: "({event: input.action})"}}}
}

func TestMemory(t *testing.T) {
	s := NewMemory()
	exerciseStore(t, s, s)
}

func exerciseStore(t *testing.T, a, b Store) {
	t.Helper()
	ctx := t.Context()
	agent := extension.Scope{TenantID: "app.demo", AgentID: "dot-default"}
	app := extension.Scope{TenantID: "app.demo", AppID: "demo"}
	foreign := extension.Scope{TenantID: "foreign", AgentID: "dot-default"}
	test := example("orders", "github")
	test.Enrichers = []extension.Enricher{{Tag: "lamp-card", CardType: "order", Type: api.RemoteHTTP, Destination: "orders"}}
	test.Tools = []extension.Tool{{RemoteToolSpec: api.RemoteToolSpec{
		Name: "get_order", Description: "Read an order", ParametersSchema: json.RawMessage(`{"type":"object"}`),
		Type: api.RemoteHTTP, EndpointURL: "https://example.org/orders", SigningSecret: "ORDERS_SIGNING", SideEffectClass: "READ_ONLY",
	}}}
	for _, bad := range []extension.Scope{{}, {TenantID: agent.TenantID, AgentID: agent.AgentID, AppID: app.AppID}, {TenantID: "foreign", AppID: "demo"}} {
		if err := a.Install(ctx, bad, test); err == nil {
			t.Fatal("invalid scope accepted")
		}
		if _, err := a.List(ctx, bad); err == nil {
			t.Fatal("invalid scope returned data")
		}
		if err := a.Remove(ctx, bad, test.ID); err == nil {
			t.Fatal("invalid scope allowed delete")
		}
	}
	for _, scope := range []extension.Scope{agent, app} {
		for range 2 {
			if err := a.Install(ctx, scope, test); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got, err := b.List(ctx, foreign); err != nil || len(got) != 0 {
		t.Fatal("cross-tenant read", err)
	}
	if err := b.Remove(ctx, foreign, test.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-tenant delete", err)
	}
	for _, dup := range []extension.Manifest{
		{ID: "other", Version: "1.0.0", Tools: test.Tools},
		{ID: "other", Version: "1.0.0", Enrichers: test.Enrichers},
		example("other", "github"),
	} {
		if err := b.Install(ctx, agent, dup); !errors.Is(err, ErrConflict) {
			t.Fatalf("duplicate not rejected: %v", err)
		}
	}
	test.Tools[0].ParametersSchema[0] = 'x'
	if err := a.Install(ctx, agent, test); err == nil {
		t.Fatal("invalid replacement")
	}
	for range 2 {
		list, err := b.List(ctx, agent)
		if err != nil || len(list) != 1 || list[0].Triggers[0].Source != "github" || !json.Valid(list[0].Tools[0].ParametersSchema) {
			t.Fatal("mutated stored package", err)
		}
		list[0].Triggers[0].Source = "changed"
		list[0].Tools[0].ParametersSchema[0] = 'x'
	}
	next := example("orders", "slack")
	next.Version = "2.0.0"
	if err := a.Install(ctx, agent, next); err != nil {
		t.Fatal(err)
	}
	if err := a.Install(ctx, agent, example("alpha", "github")); err != nil {
		t.Fatal(err)
	}
	if err := a.Install(ctx, agent, example("orders", "github")); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	got, err := b.List(ctx, agent)
	if err != nil || len(got) != 2 || got[0].ID != "alpha" || got[1].Version != "2.0.0" || len(got[1].Tools) != 0 {
		t.Fatal("update order or atomicity", err)
	}
	if err := a.Remove(ctx, agent, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(ctx, agent, "orders"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if got, err := b.List(ctx, app); err != nil || len(got) != 1 || got[0].Version != "1.0.0" {
		t.Fatal("app altered", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := a.Install(cancelled, agent, next); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled install", err)
	}
	if _, err := a.List(cancelled, agent); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled list", err)
	}
	if err := a.Remove(cancelled, agent, "alpha"); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled remove", err)
	}

	// Start from an empty scope. A row lock alone cannot protect this case.
	const workers = 12
	start := make(chan struct{})
	done := make(chan error, workers)
	for i := range workers {
		go func() {
			<-start
			target := []Store{a, b}[i%2]
			done <- target.Install(ctx, foreign, example(fmt.Sprintf("candidate-%d", i), "shared"))
		}()
	}
	close(start)
	successes := 0
	for range workers {
		err := <-done
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrConflict) {
			t.Errorf("unexpected conflict: %v", err)
		}
	}
	if successes != 1 {
		t.Fatalf("admitted %d conflicting packages", successes)
	}
}

func TestLimit(t *testing.T) {
	scope := extension.Scope{TenantID: "tenant", AgentID: "dot-default"}
	s := NewMemory()
	for i := range MaxPackages {
		id := fmt.Sprintf("p%d", i)
		if err := s.Install(t.Context(), scope, example(id, id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Install(t.Context(), scope, example("overflow", "overflow")); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := s.Install(t.Context(), scope, example("p0", "changed")); err != nil {
		t.Fatal(err)
	}
}

func TestAggregateToolLimit(t *testing.T) {
	ctx := t.Context()
	scope := extension.Scope{TenantID: "tenant", AgentID: "dot-default"}
	s := NewMemory()
	pack := func(id string, n int) extension.Manifest {
		m := extension.Manifest{ID: id, Version: "1.0.0"}
		for i := range n {
			m.Tools = append(m.Tools, extension.Tool{RemoteToolSpec: api.RemoteToolSpec{
				Name: fmt.Sprintf("%s_%d", id, i), Description: "Read", ParametersSchema: json.RawMessage(`{"type":"object"}`),
				Type: api.RemoteHTTP, EndpointURL: "https://example.org/read", SigningSecret: "SIGNING", SideEffectClass: "READ_ONLY",
			}})
		}
		return m
	}
	for i := range 8 {
		if err := s.Install(ctx, scope, pack(fmt.Sprintf("tools%d", i), 32)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Install(ctx, scope, pack("more", 1)); !errors.Is(err, ErrConflict) {
		t.Fatalf("257th tool: %v", err)
	}
	if err := s.Install(ctx, scope, pack("tools0", 31)); err != nil {
		t.Fatal(err)
	}
	if err := s.Install(ctx, scope, pack("more", 1)); err != nil {
		t.Fatal(err)
	}
}

func TestMerge(t *testing.T) {
	d := plugin.Descriptor{ID: "a", Kind: plugin.SlotProvider, Version: "1.0.0", Health: "healthy"}
	failed := d
	failed.Health = "unhealthy"
	newer := d
	newer.Version = "2.0.0"
	got := Merge([]plugin.Descriptor{newer, d}, []plugin.Descriptor{failed}, []plugin.Descriptor{d})
	if len(got) != 2 || got[0].Health != "unhealthy" || got[1].Version != "2.0.0" || d.Health != "healthy" {
		t.Fatal(got)
	}
}
