package connectors

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/providers"
)

func modernFixture(t *testing.T, handler http.HandlerFunc) (*MCPComposite, api.Scope) {
	t.Helper()
	peer := httptest.NewServer(handler)
	t.Cleanup(peer.Close)
	o := api.Scope{TenantID: "t", UserID: "user"}
	reg, err := ConfigureMCP(Config{MCP: []MCPConfig{{Name: "test", Transport: "streamable_http", URL: peer.URL, MirrorParams: true,
		Grants: []MCPGrant{{TenantID: o.TenantID, UserID: o.UserID, Tools: []string{"lookup", "invalid"}}}}}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := reg.(*MCPComposite)
	t.Cleanup(c.remote.Close)
	return c, o
}

func TestMCPStatelessHeadersAndSchemaCache(t *testing.T) {
	var probes, lists, calls atomic.Int32
	c, o := modernFixture(t, func(w http.ResponseWriter, r *http.Request) {
		var msg mcp.Message
		var p struct {
			Meta map[string]json.RawMessage `json:"_meta"`
		}
		if r.Method != "POST" || r.Header.Get("MCP-Protocol-Version") != mcp.StatelessVersion || r.Header.Get("MCP-Session-Id") != "" ||
			json.NewDecoder(r.Body).Decode(&msg) != nil || json.Unmarshal(msg.Params, &p) != nil || r.Header.Get("Mcp-Method") != msg.Method ||
			string(p.Meta["io.modelcontextprotocol/protocolVersion"]) != `"2026-07-28"` || string(p.Meta["io.modelcontextprotocol/clientCapabilities"]) != "{}" {
			t.Error("invalid stateless request metadata")
			w.WriteHeader(400)
			return
		}
		var result string
		switch msg.Method {
		case "server/discover":
			probes.Add(1)
			result = `{"resultType":"complete","supportedVersions":["2026-07-28"],"capabilities":{"tools":{}},"ttlMs":30000}`
		case "tools/list":
			lists.Add(1)
			result = `{"resultType":"complete","ttlMs":30000,"cacheScope":"public","tools":[
				{"name":"lookup","inputSchema":{"type":"object","properties":{"context":{"type":"object","properties":{"place":{"type":"string","x-mcp-header":"Region"}}},"n":{"type":"integer","x-mcp-header":"Count"},"preview":{"type":"boolean","x-mcp-header":"Preview"}}}},
				{"name":"invalid","inputSchema":{"type":"object","properties":{"a":{"type":"string","x-mcp-header":"X"},"b":{"type":"string","x-mcp-header":"x"}}}}
			]}`
		case "tools/call":
			calls.Add(1)
			if r.Header.Get("Mcp-Name") != "lookup" || r.Header.Get("Mcp-Param-Region") != "=?base64?SGVsbG8sIOS4lueVjA==?=" ||
				r.Header.Get("Mcp-Param-Count") != "42" || r.Header.Get("Mcp-Param-Preview") != "false" ||
				string(p.Meta["lamp.ai/idempotency-key"]) == "" {
				t.Error("lost parameter bindings or private operation key")
			}
			result = `{"resultType":"complete","content":[{"type":"text","text":"result","_meta":{"secret":"private"}}]}`
		default:
			t.Errorf("unexpected method %q", msg.Method)
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, msg.ID, result)
	})
	for range 3 {
		defs, err := c.List(t.Context(), o)
		if err != nil || len(defs) != 1 || defs[0].Name != "mcp_test__lookup" || defs[0].Parameters[0] != '{' {
			t.Fatal("invalid or mutated discovery", defs, err)
		}
		defs[0].Parameters[0] = '!'
	}
	raw, err := c.Invoke(api.WithToolIdempotencyKey(t.Context(), api.ToolIdempotencyKey("run", 1, "call")), o,
		providers.ToolCall{Name: "mcp_test__lookup", Arguments: `{"context":{"place":"Hello, 世界"},"n":42,"preview":false}`})
	if err != nil || strings.Contains(string(raw), "private") || !strings.Contains(string(raw), "result") ||
		probes.Load() != 1 || lists.Load() != 1 || calls.Load() != 1 {
		t.Fatalf("result=%s, err=%v, requests=%d/%d/%d", raw, err, probes.Load(), lists.Load(), calls.Load())
	}
}

func TestMCPProbeDoesNotDowngradeRecognizedErrors(t *testing.T) {
	for _, code := range []int{-32020, -32021, -32022} {
		var n atomic.Int32
		c, o := modernFixture(t, func(w http.ResponseWriter, r *http.Request) {
			n.Add(1)
			w.WriteHeader(400)
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":"private"}}`, code)
		})
		if _, err := c.List(t.Context(), o); err == nil || strings.Contains(err.Error(), "private") || n.Load() != 1 {
			t.Fatal("unexpected fallback", code, err, n.Load())
		}
	}
}

func TestMCPHeaderLimits(t *testing.T) {
	for _, schema := range []string{
		`{"properties":{"a":{"type":"string","x-mcp-header":"Bad Header"}}}`,
		`{"properties":{"a":{"type":"number","x-mcp-header":"Count"}}}`,
		`{"properties":{"a":{"items":{"type":"string","x-mcp-header":"Value"}}}}`,
		`{"allOf":[{"properties":{"a":{"type":"string","x-mcp-header":"Value"}}}]}`,
	} {
		h := mcpHTTP{mirrorParams: true}
		if h.AcceptSchema("lookup", json.RawMessage(schema)) {
			t.Error("accepted invalid header annotation", schema)
		}
	}
	h := mcpHTTP{}
	if h.AcceptSchema("lookup", json.RawMessage(`{"properties":{"a":{"type":"string","x-mcp-header":"X"}}}`)) {
		t.Error("mirrored headers without deployment approval")
	}
	if mcpHeaderValue("x\ry") != "=?base64?eA15?=" || mcpHeaderValue("=?base64?literal?=") == "=?base64?literal?=" {
		t.Fatal("header encoding")
	}
}

func TestMCPStatelessDoesNotResumeOrReplay(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "id: stale\nretry: 1\n\n")
	}))
	defer server.Close()
	h := mcpHTTP{client: server.Client(), url: server.URL, version: mcp.StatelessVersion, headers: map[string][]mcpHeader{"tool": nil}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := h.Exchange(ctx, mcp.Message{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: "tools/call", Params: json.RawMessage(`{"name":"tool"}`)}); err == nil || requests.Load() != 1 {
		t.Fatal("retried an uncertain call", err)
	}
}
