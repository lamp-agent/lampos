package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

func TestMCPStdioSampleConfig(t *testing.T) {
	f, err := os.Open("../deploy/configs/lamp.mcp.dev.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cfg, err := Load(f, func(string) string {
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.MCP) != 1 || cfg.MCP[0].Transport != "stdio" || cfg.MCP[0].Name != "clock" {
		t.Fatalf("unexpected clock sample configuration")
	}
	t.Setenv("LAMP_MCP_WORKER_TOKEN", "clock-secret")
	owner := api.Scope{TenantID: "example", UserID: "personal"}
	encodedOwner := base64.RawURLEncoding.EncodeToString([]byte(`["example","personal"]`))
	var connections atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Traceparent") != interopTraceParent || r.Header.Get("Tracestate") != interopTraceState || r.Header.Get("Baggage") != "" {
			t.Error("stdio worker handshake must propagate only W3C trace context")
		}
		if r.Header.Get("Authorization") != "Bearer clock-secret" || r.Header.Get("X-Lamp-MCP-Owner") != encodedOwner {
			http.Error(w, "unauthorized", 401)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"lamp.mcp.stdio.v1"}})
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		connections.Add(1)
		ready := false
		for {
			_, frame, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var req mcp.Message
			if len(frame) == 0 || frame[len(frame)-1] != '\n' || json.Unmarshal(frame, &req) != nil {
				t.Error("malformed stdio request")
				return
			}
			var result json.RawMessage
			switch req.Method {
			case "server/discover":
				legacy, _ := json.Marshal(mcp.Message{JSONRPC: "2.0", ID: req.ID, Error: &mcp.RPCError{Code: -32602, Message: "not initialized"}})
				if err := conn.Write(r.Context(), websocket.MessageText, append(legacy, '\n')); err != nil {
					return
				}
				continue
			case "initialize":
				result = json.RawMessage(`{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}}`)
			case "notifications/initialized":
				ready = true
				continue
			case "tools/list":
				result = json.RawMessage(`{"tools":[{"name":"utc_time","inputSchema":{"type":"object"}}]}`)
			case "tools/call":
				result = json.RawMessage(`{"content":[{"type":"text","text":"UTC"}]}`)
			default:
				t.Errorf("unexpected MCP method %q", req.Method)
				return
			}
			if req.Method != "initialize" && !ready {
				t.Error("tool operation before initialized")
			}
			raw, _ := json.Marshal(mcp.Message{JSONRPC: "2.0", ID: req.ID, Result: result})
			if err := conn.Write(r.Context(), websocket.MessageText, append(raw, '\n')); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer srv.Close()
	cfg.MCP[0].URL = "ws" + strings.TrimPrefix(srv.URL, "http") + "/mcp/stdio"
	reg, err := configuredMCP(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reg.(*connectors.MCPComposite).Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = telemetry.Extract(ctx, http.Header{"Traceparent": {interopTraceParent}, "Tracestate": {interopTraceState}, "Baggage": {"private=local"}})
	list, err := reg.List(ctx, owner)
	if err != nil || len(list) != 1 || list[0].Name != "mcp_clock__utc_time" {
		t.Fatal(list, err)
	}
	out, err := reg.Invoke(ctx, owner, providers.ToolCall{Name: list[0].Name, Arguments: "{}"})
	if err != nil || !strings.Contains(string(out), "UTC") {
		t.Fatal(string(out), err)
	}
	_, err = reg.Invoke(ctx, api.Scope{TenantID: "other", UserID: "personal"}, providers.ToolCall{Name: list[0].Name, Arguments: "{}"})
	if !errors.Is(err, api.ErrForbidden) || connections.Load() != 1 {
		t.Fatal(err, connections.Load())
	}
}
