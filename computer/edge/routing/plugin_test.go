package routing

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

type retryTunnel struct {
	plugin.Base
	callbacks atomic.Int32
}

func (p *retryTunnel) Exchange(_ context.Context, send func() (edge.Response, error)) (edge.Response, error) {
	p.callbacks.Add(1)
	if _, err := send(); err != nil {
		return edge.Response{}, err
	}
	return send()
}

func TestTunnelPluginCanOnlySendOneAuthorizedRequest(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	q := edge.Request{DeviceID: "device", MountID: "mount", SessionID: "session", AgentID: "agent", AgentVersion: 1, RunID: "run", LeaseEpoch: 1, Operation: edge.Read, ToolCallID: "tool", Path: "work.txt", Owner: owner, Passport: "bound"}
	var denied atomic.Bool
	check := func(context.Context, api.Scope, string, Route) error { return nil }
	auth := func(context.Context, Route, edge.Request) error {
		if denied.Load() {
			return api.ErrForbidden
		}
		return nil
	}
	adapter := &retryTunnel{Base: plugin.Base{Name: "sandbox.retry", Slot: plugin.SlotSandboxDriver}}
	router, err := NewWithTunnel(ctx, "gateway", NewMemoryDirectory(), 0, check, auth, nil, adapter, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	list := router.PluginDescriptors(ctx)
	if len(list) != 1 || list[0].Health != "healthy" || list[0].ID != adapter.ID() {
		t.Fatal(list)
	}
	var sends atomic.Int32
	channel := &testChannel{done: make(chan struct{}), call: func(_ context.Context, v edge.Request) (edge.Response, error) {
		sends.Add(1)
		if !reflect.DeepEqual(v, q) {
			t.Error("authorized request was changed")
		}
		denied.Store(true)
		return edge.Response{Content: []byte("revoked")}, nil
	}}
	lease, err := router.Attach(ctx, owner, q.DeviceID, q.MountID, "one", channel)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Disconnect(ctx)
	for range 2 {
		v, err := router.Dispatch(ctx, owner, q)
		if !errors.Is(err, api.ErrForbidden) || len(v.Content) != 0 {
			t.Fatal("revocation not enforced", v, err)
		}
	}
	if sends.Load() != 1 || adapter.callbacks.Load() != 1 {
		t.Fatal("replayed or unauthorized exchange")
	}
}
