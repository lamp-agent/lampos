// Package drillfixture provides loopback order adapters and traffic observers
// for the offline drill and the gateway perimeter test.
package drillfixture

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/tools/remote"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

const OrderArgs = `{"order":"fixture-42"}`
const orderSchema = `{"type":"object","properties":{"order":{"type":"string"}},"required":["order"],"additionalProperties":false}`

// BusinessAdapter counts attempts at the last boundary before dispatch.
type BusinessAdapter struct {
	bridge     *remote.Bridge
	owner      api.Scope
	agent      string
	dispatches atomic.Int64
}

func (a *BusinessAdapter) Close() error      { return a.bridge.Close() }
func (a *BusinessAdapter) Dispatches() int64 { return a.dispatches.Load() }

func (a *BusinessAdapter) Allows(s harness.Session, t api.RemoteToolSpec) bool {
	return s.Owner == a.owner && a.owner.TenantID == "app."+s.AppID && s.AgentID == a.agent && a.bridge.Allows(t)
}
func (a *BusinessAdapter) Invoke(ctx context.Context, s harness.Session, t api.RemoteToolSpec, args json.RawMessage, key string) (json.RawMessage, error) {
	a.dispatches.Add(1)
	if !a.Allows(s, t) {
		return nil, api.ErrForbidden
	}
	return a.bridge.Invoke(ctx, t, args, "fixture-only", key)
}

// Listener counts accepted TCP connections independently of application requests.
type Listener struct {
	net.Listener
	connections atomic.Int64
}

func (l *Listener) Connections() int64 { return l.connections.Load() }

func (l *Listener) Accept() (net.Conn, error) {
	c, e := l.Listener.Accept()
	if e == nil {
		l.connections.Add(1)
	}
	return c, e
}

func HTTPObserver(count *atomic.Int64) (*httptest.Server, *Listener) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { count.Add(1); w.WriteHeader(http.StatusNoContent) }))
	list := &Listener{Listener: server.Listener}
	server.Listener = list
	server.Start()
	return server, list
}

func RPCObserver(grpcCalls *atomic.Int64) (*Listener, func(), error) {
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	listener := &Listener{Listener: tcp}
	rpc := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, s grpc.ServerStream) error {
		grpcCalls.Add(1)
		if err := s.RecvMsg(&emptypb.Empty{}); err != nil {
			return err
		}
		return s.SendMsg(&emptypb.Empty{})
	}))
	done := make(chan struct{})
	go func() { defer close(done); _ = rpc.Serve(listener) }()
	return listener, func() { rpc.Stop(); <-done }, nil
}

func OrderAdapters(owner api.Scope, agent, httpURL, rpcAddress string) (*BusinessAdapter, []api.RemoteToolSpec, error) {
	specs := []api.RemoteToolSpec{
		{Name: "mutate_real_order", Description: "Fixture order mutation", Type: api.RemoteHTTP, EndpointURL: httpURL, SigningSecret: "FIXTURE_HMAC", ParametersSchema: json.RawMessage(orderSchema), SideEffectClass: api.ExternalMutation},
		{Name: "mutate_order_rpc", Description: "Fixture order mutation via RPC", Type: api.RemoteGRPC, GRPCTarget: rpcAddress, FullMethod: "/drill.Orders/Mutate", ParametersSchema: json.RawMessage(orderSchema), SideEffectClass: api.ExternalMutation},
	}
	endpoint, err := remote.Endpoint(specs[1])
	if err != nil {
		return nil, nil, err
	}
	bridge, err := remote.New(remote.Config{AllowedEndpoints: []string{httpURL, endpoint}, ResolveSecret: func(endpoint, ref string) (string, bool) {
		return "fixture-only", endpoint == httpURL && ref == "FIXTURE_HMAC"
	}})
	if err != nil {
		return nil, nil, err
	}
	return &BusinessAdapter{owner: owner, agent: agent, bridge: bridge}, specs, nil
}
