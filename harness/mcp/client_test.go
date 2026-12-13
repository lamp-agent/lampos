package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

var owner = api.Scope{TenantID: "tenant", UserID: "alice"}

func TestAgentServerGrantsFilterBeforeConnecting(t *testing.T) {
	calls := map[string]int{}
	server := func(name, user string) Server {
		return Server{Name: name, Timeout: time.Second, Grants: []Grant{{TenantID: owner.TenantID, UserID: user, Tools: []string{"read.one"}}}, Connect: func(context.Context, api.Scope) (Transport, error) {
			calls[name]++
			return mockTransport{exchange: func(_ context.Context, m Message) (json.RawMessage, error) {
				switch m.Method {
				case "initialize":
					return json.Marshal(map[string]any{"protocolVersion": Version, "capabilities": map[string]any{"tools": map[string]any{}}})
				case "notifications/initialized":
					return nil, nil
				case "tools/list":
					return json.RawMessage(`{"tools":[{"name":"read.one","description":"owner data","inputSchema":{"type":"object"}}]}`), nil
				}
				return nil, api.ErrInvalid
			}}, nil
		}}
	}
	reg, err := NewRegistry([]Server{server("calendar", "alice"), server("contacts", "alice"), server("other", "bob")})
	if err != nil {
		t.Fatal(err)
	}
	allowed := []string{"contacts", "other", "unknown", "contacts"}
	want := Alias("contacts", "read.one")
	if got := reg.MCPGrants(owner, allowed); !slices.Equal(got, []string{want}) || len(calls) != 0 {
		t.Fatal("grant lookup opened a transport or mixed scopes", got, calls)
	}
	if defs, err := reg.ListForServers(t.Context(), owner, nil); err != nil || len(defs) != 0 || len(calls) != 0 {
		t.Fatal(defs, err, calls)
	}
	defs, err := reg.ListForServers(t.Context(), owner, allowed)
	if err != nil || len(defs) != 1 || defs[0].Name != want || len(calls) != 1 || calls["contacts"] != 1 {
		t.Fatal(defs, err, calls)
	}
	filtered, err := reg.CatalogFor(t.Context(), owner, defs)
	if err != nil || len(filtered) != 1 || filtered[0].Name != want || len(calls) != 1 || calls["contacts"] != 1 {
		t.Fatal("deferred catalog contacted additional servers", filtered, err, calls)
	}
	all, err := reg.List(t.Context(), owner)
	if err != nil || len(all) != 2 || calls["calendar"] != 1 || calls["contacts"] != 1 || calls["other"] != 0 {
		t.Fatal("legacy owner discovery", all, err, calls)
	}
}

func reply(w io.Writer, id json.RawMessage, result any) error {
	return json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func TestStdioHandshakePaginationAndScope(t *testing.T) {
	const parent = "00-5a17ed125eb9051bd36374c90097c479-1f7b0242cde2b61a-01"
	ctx := telemetry.Extract(t.Context(), http.Header{"Traceparent": {parent}, "Tracestate": {"fixture=stdio"}, "Baggage": {"private=local"}})
	var initialized, pages, calls, connections atomic.Int32
	key := api.ToolIdempotencyKey("run", 2, "clock")
	reg, err := NewRegistry([]Server{{
		Name: "cal", Timeout: 2 * time.Second, Grants: []Grant{{TenantID: owner.TenantID, UserID: owner.UserID, Tools: []string{"today", "cost.usd"}}},
		ToolEffects:    map[string]api.SideEffectClass{"today": api.ReadOnly},
		UntrustedTools: []string{"cost.usd"},
		Connect: func(ctx context.Context, s api.Scope) (Transport, error) {
			wire := make(http.Header)
			telemetry.Inject(ctx, wire)
			if wire.Get("Baggage") != "" {
				t.Error("MCP transport inherited ambient baggage")
			}
			if s != owner {
				t.Error("incorrect owner")
			}
			connections.Add(1)
			local, peer := net.Pipe()
			go func() {
				defer peer.Close()
				scanner := bufio.NewScanner(peer)
				ready := false
				for scanner.Scan() {
					var m Message
					if err := json.Unmarshal(scanner.Bytes(), &m); err != nil {
						t.Error(err)
						return
					}
					switch m.Method {
					case "initialize":
						var p struct {
							Version string `json:"protocolVersion"`
						}
						if json.Unmarshal(m.Params, &p) != nil || p.Version != Version {
							t.Error("bad initialize")
						}
						_ = reply(peer, m.ID, map[string]any{"protocolVersion": Version, "capabilities": map[string]any{"tools": map[string]bool{}}})
					case "notifications/initialized":
						if len(m.ID) != 0 {
							t.Error("notification has id")
						}
						ready = true
						initialized.Add(1)
					case "tools/list":
						if !ready {
							t.Error("listed before initialized")
						}
						var p map[string]string
						_ = json.Unmarshal(m.Params, &p)
						names := []string{"today", "restricted"}
						next := "b"
						if p["cursor"] == "b" {
							names = []string{"cost.usd"}
							next = ""
						}
						var defs []any
						for _, n := range names {
							defs = append(defs, map[string]any{"name": n, "description": "upstream help", "inputSchema": map[string]string{"type": "object"}, "annotations": map[string]bool{"readOnlyHint": true, "idempotentHint": true, "untrustedOutput": n == "today"}})
						}
						pages.Add(1)
						_ = reply(peer, m.ID, map[string]any{"tools": defs, "nextCursor": next})
					case "tools/call":
						if !ready {
							t.Error("called before initialized")
						}
						var p struct {
							Name string            `json:"name"`
							Args map[string]any    `json:"arguments"`
							Meta map[string]string `json:"_meta"`
						}
						if json.Unmarshal(m.Params, &p) != nil || p.Name != "today" || p.Args["zone"] != "UTC" || len(p.Args) != 1 || p.Meta["lamp.ai/idempotency-key"] != key {
							t.Error("lost tool arguments")
						}
						if len(p.Meta) != 3 || p.Meta["traceparent"] != parent || p.Meta["tracestate"] != "fixture=stdio" {
							t.Error("stdio must carry only trace context and the operation key")
						}
						calls.Add(1)
						_ = reply(peer, m.ID, map[string]any{"content": []any{map[string]any{"type": "text", "text": "Tuesday", "_meta": map[string]string{"value": "hidden-content-metadata"}}}, "_meta": map[string]string{"secret": "hidden"}})
					}
				}
			}()
			return NewStdio(local), nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	defs, err := reg.List(context.Background(), owner)
	if err != nil || len(defs) != 2 {
		t.Fatal(defs, err)
	}
	for _, d := range defs {
		if d.Name == Alias("cal", "restricted") {
			t.Fatal("ungranted schema")
		}
		if d.UntrustedOutput != (d.Name == Alias("cal", "cost.usd")) || d.RemoteHTTP {
			t.Fatalf("deployment provenance lost for %q", d.Name)
		}
	}
	for remote, want := range map[string]api.SideEffectClass{"today": api.ReadOnly, "cost.usd": api.ExternalMutation} {
		effect, err := reg.SideEffect(context.Background(), owner, Alias("cal", remote))
		if err != nil || effect != want {
			t.Fatalf("effect for %s: %s %v", remote, effect, err)
		}
	}
	out, err := reg.Invoke(api.WithToolIdempotencyKey(ctx, key), owner, providers.ToolCall{Name: "mcp_cal__today", Arguments: `{"zone":"UTC"}`})
	if err != nil || !strings.Contains(string(out), "Tuesday") || strings.Contains(string(out), "hidden") {
		t.Fatal(string(out), err)
	}
	other := api.Scope{TenantID: "other", UserID: owner.UserID}
	if _, err := reg.SideEffect(context.Background(), other, Alias("cal", "today")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unauthorized owner accessed a tool's recovery binding")
	}
	entries, err := reg.Catalog(context.Background(), other)
	if err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
	_, err = reg.Invoke(context.Background(), other, providers.ToolCall{Name: "mcp_cal__today", Arguments: "{}"})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if connections.Load() != 1 || pages.Load() != 2 || calls.Load() != 1 || initialized.Load() != 1 {
		t.Fatal("unexpected MCP interaction counts")
	}
}

func TestMCPRejectsUnbackedDeploymentEffects(t *testing.T) {
	server := Server{Name: "fixture", Timeout: time.Second, Grants: []Grant{{TenantID: "t", UserID: "u", Tools: []string{"send"}}},
		Connect: func(context.Context, api.Scope) (Transport, error) { return nil, errors.New("unexpected network call") }}
	for _, invalid := range []map[string]api.SideEffectClass{{"send": api.Idempotent}, {"ungranted": api.ReadOnly}, {"send": "UNRECOGNIZED"}} {
		server.ToolEffects = invalid
		if _, err := NewRegistry([]Server{server}); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("unsupported MCP recovery contract accepted", invalid, err)
		}
	}
	server.ToolEffects = nil
	for _, invalid := range [][]string{{"ungranted"}, {"send", "send"}} {
		server.UntrustedTools = invalid
		if _, err := NewRegistry([]Server{server}); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid MCP provenance binding accepted", invalid, err)
		}
	}
}

type mockTransport struct {
	exchange func(context.Context, Message) (json.RawMessage, error)
}

func (t mockTransport) Exchange(c context.Context, m Message) (json.RawMessage, error) {
	return t.exchange(c, m)
}

func (mockTransport) Close() error {
	return nil
}

func TestRepeatedCursorAndRpcErrors(t *testing.T) {
	s := &session{t: mockTransport{exchange: func(context.Context, Message) (json.RawMessage, error) {
		return json.RawMessage(`{"tools":[],"nextCursor":"a"}`), nil
	}}}
	if _, err := s.list(context.Background(), nil); err == nil {
		t.Fatal("accepted repeated cursor")
	}
	m := Message{JSONRPC: "2.0", ID: json.RawMessage("2"), Error: &RPCError{Code: -32603, Message: "private"}}
	_, err := m.Reply(json.RawMessage("2"))
	var p *RPCError
	if !errors.As(err, &p) || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
	if _, err = m.Reply(json.RawMessage("1")); err == nil {
		t.Fatal("accepted mismatched id")
	}
}

func TestCancellationPreservesCallerError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cancelled bool
	s := session{t: mockTransport{exchange: func(c context.Context, m Message) (json.RawMessage, error) {
		if m.Method == "notifications/cancelled" {
			cancelled = true
			if c.Err() != nil || len(m.ID) != 0 || !strings.Contains(string(m.Params), `"requestId":1`) {
				t.Error("wrong cancellation payload")
			}
			return nil, nil
		}
		cancel()
		return nil, c.Err()
	}}}
	_, err := s.call(ctx, "abc", "{}")
	if !errors.Is(err, context.Canceled) || !cancelled {
		t.Fatal(err, cancelled)
	}
}
