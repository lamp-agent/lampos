package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type mcpDiscoveryModel struct {
	providers.Loopback
	requests []providers.ChatRequest
}

func (m *mcpDiscoveryModel) Stream(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	m.requests = append(m.requests, q)
	var call providers.ToolCall
	switch len(m.requests) {
	case 1:
		call = providers.ToolCall{ID: "find", Name: "search_tools", Arguments: `{"query":"mcp_catalog__lookup"}`}
	case 2:
		call = providers.ToolCall{ID: "invoke", Name: "mcp_catalog__lookup", Arguments: "{}"}
	default:
		return emit(providers.ChatDelta{Text: "done", FinishReason: "stop"})
	}
	return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{call}, FinishReason: "tool_calls"})
}

func newMCPCatalogServer(t *testing.T, lists, invocations *atomic.Int32) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var req mcp.Message
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var result string
		switch req.Method {
		case "server/discover":
			w.WriteHeader(http.StatusBadRequest)
			return
		case "initialize":
			result = fmt.Sprintf(`{"protocolVersion":%q,"capabilities":{"tools":{}}}`, mcp.Version)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
			return
		case "tools/list":
			lists.Add(1)
			result = `{"tools":[{"name":"lookup","description":"Find a product","inputSchema":{"type":"object"}},{"name":"ungranted","inputSchema":{"type":"object"}}]}`
		case "tools/call":
			invocations.Add(1)
			result = `{"content":[{"type":"text","text":"authorized product"}]}`
		default:
			t.Errorf("unexpected MCP method %s", req.Method)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, req.ID, result)
	}))
	t.Cleanup(server.Close)
	return server
}

func TestMCPDiscoveryBesideNativeToolsOnRunTurn(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "catalog", UserID: "user"}
	var lists, invocations atomic.Int32
	server := newMCPCatalogServer(t, &lists, &invocations)
	tools, err := configuredMCP(Config{MCP: []MCPConfig{{
		Name: "catalog", Transport: "streamable_http", URL: server.URL, UntrustedTools: []string{"lookup"},
		Grants:      []MCPGrant{{TenantID: owner.TenantID, UserID: owner.UserID, Tools: []string{"lookup"}}},
		ToolEffects: map[string]api.SideEffectClass{"lookup": api.ReadOnly},
	}}}, operationalTools{})
	if err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	agents := db.AgentRegistry()
	const agentID = "catalog-companion"
	if _, err := agents.Create(ctx, owner, registry.Definition{ID: agentID, Archetype: registry.Companion}, registry.Version{
		SystemPrompt: "Look up products.", ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"read_artifact", "search_tools"}, AllowedMCPServers: []string{"catalog"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := agents.Install(ctx, owner, agentID, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	s, err := db.OpenAgentSession(ctx, owner, agentID, "")
	if err != nil {
		t.Fatal(err)
	}
	model := &mcpDiscoveryModel{}
	h, err := engine.New(engine.Config{Store: db, Agents: agents, Artifacts: artifacts.NewMemoryWithSessions(db), Tools: tools, ActiveToolThreshold: 1,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err := h.RunTurn(ctx, owner, s.ID, engine.TurnInput{Text: "find a product"}, nil); err != nil {
		t.Fatal(err)
	}
	if len(model.requests) != 3 || lists.Load() != 1 || invocations.Load() != 1 {
		t.Fatalf("model steps=%d lists=%d tool executions=%d", len(model.requests), lists.Load(), invocations.Load())
	}
	for i, q := range model.requests {
		has := func(name string) bool {
			return slices.ContainsFunc(q.Tools, func(d providers.ToolDefinition) bool { return d.Name == name })
		}
		if !has("read_artifact") || has("mcp_catalog__lookup") != (i > 0) {
			t.Fatalf("unexpected tools at model step %d: %+v", i+1, q.Tools)
		}
		if i > 0 && !slices.ContainsFunc(q.Tools, func(d providers.ToolDefinition) bool {
			return d.Name == "mcp_catalog__lookup" && d.UntrustedOutput
		}) {
			t.Fatalf("loading the deferred MCP schema lost provenance at step %d", i+1)
		}
		serialized, _ := json.Marshal(q.Tools)
		if strings.Contains(string(serialized), "ungranted") {
			t.Fatal("ungranted tool exposed")
		}
	}
}
