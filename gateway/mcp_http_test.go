package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

func TestConfiguredMCPStreamableHTTP(t *testing.T) {
	ctx := telemetry.Extract(t.Context(), http.Header{"Traceparent": {interopTraceParent}, "Tracestate": {interopTraceState}, "Baggage": {"private=local"}})
	owner := api.Scope{TenantID: "t", UserID: "u"}
	key := api.ToolIdempotencyKey("run", 1, "say-1")
	t.Setenv("LAMP_TEST_MCP_TOKEN", "owner-key")
	var closed, executed atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer owner-key" || r.Header.Get("MCP-Protocol-Version") != mcp.Version {
			t.Error("credentials or version missing")
		}
		if r.Method == http.MethodDelete {
			if r.Header.Get("MCP-Session-Id") != "session-A" {
				t.Error("missing session id on DELETE")
			}
			closed.Add(1)
			w.WriteHeader(204)
			return
		}
		if !strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
			t.Error("SSE not accepted")
		}
		var req mcp.Message
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		if req.Method != "initialize" && r.Header.Get("MCP-Session-Id") != "session-A" {
			t.Error("session id lost")
		}
		var envelope struct {
			Meta map[string]string `json:"_meta"`
		}
		if json.Unmarshal(req.Params, &envelope) != nil || envelope.Meta["traceparent"] != interopTraceParent ||
			envelope.Meta["tracestate"] != interopTraceState || r.Header.Get("Traceparent") != interopTraceParent ||
			r.Header.Get("Tracestate") != interopTraceState || r.Header.Get("Baggage") != "" ||
			envelope.Meta["baggage"] != "" || strings.Contains(string(req.Params), "private=local") {
			t.Errorf("incorrect trace propagation for %s", req.Method)
		}
		if r.Header.Get("Idempotency-Key") != "" || req.Method != "tools/call" && strings.Contains(string(req.Params), key) {
			t.Error("durable key leaked into transport retry handling or session setup")
		}
		switch req.Method {
		case "initialize":
			w.Header().Set("MCP-Session-Id", "session-A")
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"%s","capabilities":{"tools":{}}}}`, req.ID, mcp.Version)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, ": heartbeat\n\nid: page-start\nevent: message\ndata:\n\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/message\",\"params\":{}}\n\n")
			fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%s,\ndata: \"result\":{\"tools\":[{\"name\":\"say\",\"description\":\"Say hello\",\"inputSchema\":{\"type\":\"object\"}}]}}\n\n", req.ID)
		case "tools/call":
			var call struct {
				Arguments map[string]any    `json:"arguments"`
				Meta      map[string]string `json:"_meta"`
			}
			if json.Unmarshal(req.Params, &call) != nil || len(call.Arguments) != 0 || call.Meta["lamp.ai/idempotency-key"] != key {
				t.Error("missing out-of-band operation key in actual MCP HTTP invocation")
			}
			executed.Add(1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"content":[{"type":"text","text":"tool-specific error"}],"isError":true}}`, req.ID)
		default:
			t.Errorf("unexpected method %q", req.Method)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	cfg, err := Load(strings.NewReader(fmt.Sprintf(`listen: "127.0.0.1:8080"
mcp:
  - name: greet
    transport: streamable_http
    protocol_version: "2025-11-25"
    url: %q
    timeout: 1s
    untrusted_output: true
    grants: [{tenant_id: t, user_id: u, token_env: LAMP_TEST_MCP_TOKEN, tools: [say]}]
`, server.URL)), func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	c, err := configuredMCP(cfg, clockTools{})
	if err != nil {
		t.Fatal(err)
	}
	defs, err := c.List(ctx, owner)
	if err != nil || len(defs) != 2 || defs[0].UntrustedOutput || !defs[1].UntrustedOutput || defs[1].RemoteHTTP {
		t.Fatal("server provenance did not survive MCP registration", defs, err)
	}
	list, err := c.(tools.ScopedCatalog).CatalogFor(t.Context(), owner, defs)
	if err != nil || len(list) != 2 {
		t.Fatal(list, err)
	}
	if list[1].Name != "mcp_greet__say" || list[1].AlwaysLoaded || list[0].SideEffectClass != api.ReadOnly || list[1].SideEffectClass != api.ExternalMutation {
		t.Fatal(list)
	}
	raw, err := c.Invoke(api.WithToolIdempotencyKey(ctx, key), owner, providers.ToolCall{Name: list[1].Name, Arguments: "{}"})
	if err != nil || !strings.Contains(string(raw), `"isError":true`) {
		t.Fatal(string(raw), err)
	}
	_, err = c.Invoke(context.Background(), api.Scope{TenantID: "t", UserID: "other"}, providers.ToolCall{Name: list[1].Name, Arguments: "{}"})
	if closed.Load() != 0 {
		t.Fatal("MCP session closed before registry drain")
	}
	c.(*connectors.MCPComposite).Close()
	if !errors.Is(err, api.ErrForbidden) || closed.Load() != 1 || executed.Load() != 1 {
		t.Fatal(err, closed.Load(), executed.Load())
	}
}
