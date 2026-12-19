package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/routing"
	"github.com/lamp-agent/lampos/gateway/edgeregistry"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/redis/go-redis/v9"
)

type peerReadChannel struct {
	done  chan struct{}
	once  sync.Once
	calls atomic.Int32
}

type routeMountRegistry struct {
	edge.Registry
	target  edge.Target
	current edge.Identity
}

func (r *routeMountRegistry) Binding(context.Context, api.Scope, string) (edge.Target, error) {
	return r.target, nil
}
func (r *routeMountRegistry) DeviceIdentity(context.Context, string) (edge.Identity, error) {
	return r.current, nil
}

func TestAuthenticatedEdgeRouteIntersectsSignedOperationWithCurrentMount(t *testing.T) {
	ctx := t.Context()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	q := edge.Request{Owner: api.Scope{TenantID: "t", UserID: "alice"}, DeviceID: "paired", MountID: "repo", AgentID: "reviewer", AgentVersion: 1, SessionID: "sess", RunID: "run", LeaseEpoch: 1, ToolCallID: "call"}
	scopes := []string{}
	for _, op := range []string{edge.Write, edge.Delete, edge.Exec, edge.Preview} {
		scopes = append(scopes, edge.ScopeFor(op))
	}
	parent, err := identity.AgentRootGrant(q.Owner, "dot", q.SessionID, q.AgentID, q.AgentVersion, scopes, 0)
	if err != nil {
		t.Fatal(err)
	}
	check := func(context.Context, api.Scope, identity.Actor) error { return nil }
	_, lease, err := keys[identity.Runtime].MintAgentPassport(ctx, parent, identity.DelegationSpec{DotID: "dot", AgentID: q.AgentID, AgentVersion: q.AgentVersion, SessionID: q.SessionID, RunID: q.RunID, LeaseEpoch: q.LeaseEpoch, Scopes: scopes}, check)
	if err != nil {
		t.Fatal(err)
	}
	at := routing.Route{Gateway: "gateway", Generation: "first"}
	reg := &routeMountRegistry{target: edge.Target{DeviceID: q.DeviceID, MountID: q.MountID}, current: edge.Identity{Owner: q.Owner, MountID: q.MountID, GatewayID: at.Gateway, ConnectionID: at.Generation}}
	verifier, err := keys[identity.Gateway].EdgeVerifier()
	if err != nil {
		t.Fatal(err)
	}
	var probes atomic.Int32
	runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != brainPrefix+"VerifyEdgeRead" {
			t.Error("unexpected authority check", r.URL.Path)
		}
		probes.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer runtime.Close()
	brain, err := newBrainClient(runtime.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()
	s := &service{edgeRegistry: reg, edgeVerifier: verifier, brain: brain}
	for _, op := range []string{edge.Write, edge.Delete, edge.Exec, edge.Preview} {
		r := q
		r.Operation = op
		switch op {
		case edge.Write, edge.Delete:
			r.Path = "work.txt"
		case edge.Exec:
			r.Argv, r.Cwd, r.ApprovalID = []string{"pwd"}, ".", "confirmed"
		case edge.Preview:
			r.Port = 3000
		}
		r.Passport, err = keys[identity.Runtime].MintEdgePassport(ctx, lease, r, check, func(context.Context, edge.Request) error { return nil })
		if err != nil {
			t.Fatal(op, err)
		}
		reg.current.Capabilities = edge.Capabilities{Read: true}
		before := probes.Load()
		if err := s.authorizeEdgeRoute(ctx, at, r); !errors.Is(err, api.ErrForbidden) || probes.Load() != before {
			t.Fatal("read-only mount reached dispatch", op, err)
		}
		reg.current.Capabilities = edge.Capabilities{Read: true, Write: true, Exec: true, PreviewPorts: []int{3000}}
		if err := s.authorizeEdgeRoute(ctx, at, r); err != nil || probes.Load() != before+1 {
			t.Fatal("opted-in operation skipped active lease check", op, err)
		}
		if op == edge.Preview {
			reg.current.Capabilities.PreviewPorts = []int{5173}
			if err := s.authorizeEdgeRoute(ctx, at, r); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("other port allowed", err)
			}
		}
	}
}

func TestEdgePeerFramesCarryMaximumWriteAndExecutionOutput(t *testing.T) {
	q := edgeEnvelope{Request: edge.Request{Content: bytes.Repeat([]byte{0xff}, edge.MaxWriteBytes)}}
	wire, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	var got edgeEnvelope
	if err := decodeEdgePeerMessage(bytes.NewReader(wire), &got, edgePeerRequestLimit); err != nil || !bytes.Equal(got.Request.Content, q.Request.Content) {
		t.Fatal("write frame", err)
	}
	output := bytes.Repeat([]byte{0xff}, edge.MaxExecOutputBytes)
	wire, err = json.Marshal(edge.Response{Stdout: output, Stderr: output})
	if err != nil {
		t.Fatal(err)
	}
	var res edge.Response
	if err := decodeEdgePeerMessage(bytes.NewReader(wire), &res, edgePeerResponseLimit); err != nil || !bytes.Equal(res.Stdout, output) || !bytes.Equal(res.Stderr, output) {
		t.Fatal("exec frame", err)
	}
}

func TestEdgeDiscoveryConfig(t *testing.T) {
	const yaml = "listen: 127.0.0.1:8080\nedge:\n  enabled: true\n  advertise_url: https://gateway.internal\n"
	noEnv := func(string) string { return "" }
	cfg, err := Load(strings.NewReader(yaml), noEnv)
	if err != nil || cfg.Edge.AdvertiseURL != "https://gateway.internal" || cfg.Edge.DiscoveryTTL != 30*time.Second {
		t.Fatalf("discovery defaults: %+v, %v", cfg.Edge, err)
	}
	override := func(key string) string {
		if key == "LAMP_EDGE_ADVERTISE_URL" {
			return "http://127.0.0.1:9100"
		}
		return ""
	}
	cfg, err = Load(strings.NewReader(yaml+"  discovery_ttl: 5s\n"), override)
	if err != nil || cfg.Edge.AdvertiseURL != "http://127.0.0.1:9100" || cfg.Edge.DiscoveryTTL != 5*time.Second {
		t.Fatalf("discovery overrides: %+v, %v", cfg.Edge, err)
	}
	for _, origin := range []string{"http://10.0.0.1", "https://8.8.8.8", "https://user:pwd@peer", "https://peer/other"} {
		c := EdgeConfig{AdvertiseURL: origin}
		if !errors.Is(c.validate(), api.ErrInvalid) {
			t.Errorf("accepted advertised origin %q", origin)
		}
	}
}

func TestEdgeDiscoveryRoutesSplitPeers(t *testing.T) {
	addr := edgeTestValkey(t)
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	ownerCtx, drain := context.WithCancel(t.Context())
	defer drain()
	ctx := t.Context()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if _, err := keys[identity.Gateway].VerifyWorkload(raw, identity.Runtime); err != nil || r.URL.Path != edgeRPCPath {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		writeJSON(w, http.StatusOK, edge.Response{Content: []byte("file")})
	}))
	defer server.Close()
	const ttl = 900 * time.Millisecond
	id := newUUID()
	registry := edgeregistry.NewMemory(nil)
	gw := &service{
		roles: Roles{Gateway: true}, access: &access{userAuthority: keys[identity.Gateway]}, edgeRegistry: registry,
		cache:  redis.NewClient(&redis.Options{Addr: addr}),
		config: Config{Edge: EdgeConfig{Enabled: true, GatewayID: id, AdvertiseURL: server.URL, DiscoveryTTL: ttl}},
	}
	defer gw.close()
	if err := gw.initEdgeRouting(ownerCtx); err != nil {
		t.Fatal(err)
	}
	rt := &service{
		roles: Roles{Harness: true}, runtimeAuthority: keys[identity.Runtime], edgeRegistry: registry,
		cache: redis.NewClient(&redis.Options{Addr: addr}), config: Config{Edge: EdgeConfig{Enabled: true}},
	}
	defer rt.close()
	if err := rt.initEdgeRouting(ctx); err != nil {
		t.Fatal(err)
	}
	if v, err := rt.forwardEdge(ctx, routing.Route{Gateway: id}, edge.Request{Operation: edge.Read}); err != nil || string(v.Content) != "file" {
		t.Fatalf("discovered peer RPC: content %q, error %v", v.Content, err)
	}
	rt.config.Edge.Gateways = map[string]string{id: "https://static.internal"}
	if origin, err := rt.edgeGatewayURL(ctx, id); err != nil || origin != "https://static.internal" {
		t.Fatalf("static peer: %s, %v", origin, err)
	}
	rt.config.Edge.Gateways = nil
	time.Sleep(ttl + ttl/2)
	if origin, err := rt.edgeGatewayURL(ctx, id); err != nil || origin != server.URL {
		t.Fatalf("heartbeat lost: %s, %v", origin, err)
	}
	drain()
	gw.stopEdgeAdvertisement()
	if _, err := rt.edgeGatewayURL(ctx, id); !errors.Is(err, routing.ErrDisconnected) {
		t.Fatalf("drained peer: %v", err)
	}
}

func (c *peerReadChannel) Done() <-chan struct{} { return c.done }
func (c *peerReadChannel) Close() error          { c.once.Do(func() { close(c.done) }); return nil }
func (c *peerReadChannel) Call(_ context.Context, q edge.Request) (edge.Response, error) {
	c.calls.Add(1)
	return edge.Response{Content: []byte(q.Path)}, nil
}

func TestEdgeInternalRPCRequiresPeerAndBoundRead(t *testing.T) {
	ctx := t.Context()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	expected := edge.Request{Owner: api.Scope{TenantID: "tenant", UserID: "u"}, DeviceID: "device", MountID: "repo", RunID: "run", SessionID: "session", AgentID: "research", AgentVersion: 1, LeaseEpoch: 2, Operation: edge.Read, Path: "README.md", Passport: "test-bound-request", ToolCallID: "observe"}
	dir := routing.NewMemoryDirectory()
	route := routing.Route{Gateway: "gateway-a", Generation: "one"}
	check := func(_ context.Context, o api.Scope, device string, at routing.Route) error {
		if o != expected.Owner || device != expected.DeviceID || at != route {
			return api.ErrForbidden
		}
		return nil
	}
	accept := func(_ context.Context, at routing.Route, q edge.Request) error {
		if !reflect.DeepEqual(q, expected) || at != route {
			return api.ErrForbidden
		}
		return nil
	}
	owner := &service{roles: Roles{Gateway: true}, access: &access{userAuthority: keys[identity.Gateway]}}
	owner.edgeRouter, err = routing.New(route.Gateway, dir, time.Second, check, accept, nil)
	if err != nil {
		t.Fatal(err)
	}
	ch := &peerReadChannel{done: make(chan struct{})}
	l, err := owner.edgeRouter.Attach(ctx, expected.Owner, expected.DeviceID, expected.MountID, route.Generation, ch)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Disconnect(ctx)
	mux := http.NewServeMux()
	owner.mountEdgeRPC(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	runtime := &service{runtimeAuthority: keys[identity.Runtime], edgePeerHTTP: newEdgeHTTP(), config: Config{Edge: EdgeConfig{Gateways: map[string]string{route.Gateway: server.URL}}}}
	defer runtime.edgePeerHTTP.CloseIdleConnections()
	got, err := runtime.forwardEdge(ctx, route, expected)
	if err != nil || string(got.Content) != expected.Path {
		t.Fatal(got, err)
	}
	bad := expected
	bad.MountID = "other"
	if _, err = runtime.forwardEdge(ctx, route, bad); err == nil {
		t.Fatal("accepted changed mount")
	}
	signed, err := keys[identity.Gateway].MintWorkload(identity.Gateway)
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequestWithContext(ctx, "POST", server.URL+edgeRPCPath, nil)
	req.Header.Set("Authorization", "Bearer "+signed)
	res, err := runtime.edgePeerHTTP.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 401 || ch.calls.Load() != 1 {
		t.Fatalf("wrong workload accepted: status=%d calls=%d", res.StatusCode, ch.calls.Load())
	}
	var redirected atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer trap.Close()
	redirect := httptest.NewServer(http.RedirectHandler(trap.URL, 307))
	defer redirect.Close()
	runtime.config.Edge.Gateways[route.Gateway] = redirect.URL
	if _, err = runtime.forwardEdge(ctx, route, expected); err == nil || redirected.Load() != 0 {
		t.Fatal("forwarded credentials through a redirect")
	}
	for _, uri := range []string{"http://10.0.0.8", "https://8.8.8.8", "https://gateway.internal/path", "https://x:basic@gateway.internal", "file:///tmp/gateway"} {
		c := EdgeConfig{Gateways: map[string]string{"peer": uri}}
		if c.validate() == nil {
			t.Fatal("accepted unsafe peer config", uri)
		}
	}
}
