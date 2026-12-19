package gateway

import (
	"context"
	"database/sql"
	"errors"
	"net/http/httptest"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	extstore "github.com/lamp-agent/lampos/pkg/plugin/extension/store"
	"github.com/lamp-agent/lampos/providers"
)

type mcpActivationAssistant struct {
	providers.Loopback
	server string
}

func (a mcpActivationAssistant) Stream(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	last := q.Messages[len(q.Messages)-1]
	if last.Role == api.User {
		tool := "mcp_" + a.server + "__lookup"
		index := slices.IndexFunc(q.Tools, func(d providers.ToolDefinition) bool { return d.Name == tool })
		if (index >= 0) != (last.Parts[0].Text == "enabled") {
			return errors.New("wrong dynamic MCP discovery state")
		}
		if index >= 0 {
			if !q.Tools[index].UntrustedOutput {
				return errors.New("personal MCP output is trusted")
			}
			return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "find", Name: tool, Arguments: "{}"}}, FinishReason: "tool_calls"})
		}
	}
	return emit(providers.ChatDelta{Text: "done", FinishReason: "stop"})
}

func TestMCPHubActivatesAndRevokesAgentTools(t *testing.T) {
	for _, mode := range []string{"memory", "postgres", "postgres-oauth"} {
		t.Run(mode, func(t *testing.T) {
			driver := mode
			name := "github"
			if mode == "postgres-oauth" {
				driver = "postgres"
				name = "workspace-docs"
			}
			ctx := t.Context()
			keys, err := identity.NewDevelopmentAuthorities()
			if err != nil {
				t.Fatal(err)
			}
			var lists, calls atomic.Int32
			server := newMCPCatalogServer(t, &lists, &calls)
			s := &service{roles: Roles{Harness: true, Gateway: true}, access: studioAccess(), runtimeAuthority: keys[identity.Runtime],
				config: Config{Storage: StorageConfig{Driver: driver}, MCP: []MCPConfig{{
					Name: name, URL: server.URL, Transport: "streamable_http", RequireInstall: true,
					Grants:      []MCPGrant{{TenantID: studioOwner.TenantID, UserID: studioOwner.UserID, Tools: []string{"lookup"}}},
					ToolEffects: map[string]api.SideEffectClass{"lookup": api.ReadOnly},
				}}}}
			if driver == "postgres" {
				dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("set LAMP_TEST_POSTGRES_DSN")
				}
				s.db, err = sql.Open("postgres", agentFixturePostgres(t, dsn))
				if err != nil {
					t.Fatal(err)
				}
				defer s.db.Close()
				repo := store.NewPostgres(s.db)
				s.repo, s.runs, s.workbenchHistory, s.agents, s.extensions = repo, repo, repo, registry.NewPostgres(s.db), extstore.NewPostgres(s.db)
			} else {
				repo := store.NewMemory()
				s.repo, s.runs, s.workbenchHistory, s.agents, s.extensions = repo, repo, repo, repo.AgentRegistry(), extstore.NewMemory()
			}
			if _, _, err := s.repo.EnsureDot(ctx, studioOwner); err != nil {
				t.Fatal(err)
			}
			var authorize func(replaceID string) string
			if mode == "postgres-oauth" {
				authorize = configureMCPTestOAuth(t, s, server.Config.Handler)
			}
			tools, err := configureMCP(s.config, nil, s)
			if err != nil {
				t.Fatal(err)
			}
			s.outboundMCP = tools.(*connectors.MCPComposite)
			defer s.outboundMCP.Close()
			cfg := engine.Config{Store: s.repo, Durable: s.runs, Agents: s.agents, Tools: tools, RunPollInterval: 15 * time.Millisecond,
				Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(),
				ApprovalTools: []string{"mcp_" + name + "__lookup"},
				Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
					return mcpActivationAssistant{server: name}, nil
				}}
			s.configureRunIdentity(&cfg)
			s.kernel, err = engine.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.kernel.Close()
			h := httptest.NewServer(s.handler(func() bool { return true }))
			defer h.Close()
			client := splitAgentClient{t, h.URL + agentAPIPrefix, "owner"}
			client.request("POST", "/agents", "", createAgent{ID: "reader", Visibility: registry.Private, Archetype: registry.Companion, Version: registry.Version{
				SystemPrompt: "Read issues.", ToolPolicy: registry.ToolPolicy{AllowedMCPServers: []string{name}},
			}}, nil, 201)
			turn := func(text, key string, expected int32, beforeApproval func()) {
				t.Helper()
				var receipt agentRunReceipt
				client.request("POST", "/agents/reader/messages", key, map[string]string{"text": text}, &receipt, 202)
				deadline := time.Now().Add(10 * time.Second)
				approved := false
				for {
					var run store.Run
					client.request("GET", "/runs/"+receipt.Run, "", nil, &run, 200)
					if run.Status == store.RunCompleted {
						break
					}
					if run.Status == store.RunWaitingApproval && !approved && run.Interaction != nil {
						if beforeApproval != nil {
							beforeApproval()
						}
						i := run.Interaction
						client.request("POST", "/runs/"+receipt.Run+"/hitl", "", store.InteractionDecision{
							InteractionID: i.InteractionID, CallID: i.CallID, Decision: store.Approve,
						}, nil, 200)
						approved = true
						continue
					}
					if time.Now().After(deadline) || run.Status != store.RunQueued && run.Status != store.RunRunning {
						t.Fatalf("turn %s: %s %s", key, run.Status, run.LastError)
					}
					time.Sleep(15 * time.Millisecond)
				}
				if approved != (text == "enabled") || calls.Load() != expected || lists.Load() != expected {
					t.Fatalf("%s lists=%d calls=%d", key, lists.Load(), calls.Load())
				}
			}
			path := "/mcp/catalog/" + name + "/install"
			var saved mcpHubEntry
			client.request("POST", path, "", map[string]any{"agent_ids": []string{"reader"}}, &saved, 200)
			if authorize != nil {
				if saved.Status != "needs_oauth" || saved.OAuthProvider != connectors.MCPProviderID(name) || saved.OAuthConnection != "" {
					t.Fatal(saved)
				}
				other := splitAgentClient{t, h.URL + agentAPIPrefix, "other-tenant"}
				other.request("POST", path, "", map[string]any{"activate": true}, nil, 404)
				var page struct {
					Servers []mcpHubEntry `json:"servers"`
				}
				other.request("GET", "/mcp/catalog", "", nil, &page, 200)
				if slices.ContainsFunc(page.Servers, func(entry mcpHubEntry) bool { return entry.ID == name }) {
					t.Fatal("private server disclosed to a different tenant")
				}
			} else if !saved.Registered || !saved.CanActivate || saved.Status != "registered" {
				t.Fatal(saved)
			}
			turn("disabled", "before", 0, nil)
			client.request("POST", path, "", map[string]any{"activate": true, "agent_ids": []string{"reader"}, "endpoint": "https://unapproved.invalid/"}, nil, 403)
			enable := func() string {
				t.Helper()
				var entry mcpHubEntry
				client.request("POST", path, "", map[string]any{"activate": true, "agent_ids": []string{"reader"}}, &entry, 200)
				if entry.Status != "policy_ready" || !entry.Registered {
					t.Fatal(entry)
				}
				records, err := s.extensions.ListMCP(ctx, studioOwner)
				if err != nil || len(records) != 1 || records[0].Generation == "" {
					t.Fatal("no activation generation", err)
				}
				return records[0].Generation
			}
			var account string
			if authorize != nil {
				client.request("POST", path, "", map[string]any{"activate": true, "agent_ids": []string{"reader"}}, &saved, 200)
				if saved.Status != "needs_oauth" {
					t.Fatal(saved)
				}
				turn("disabled", "no-oauth", 0, nil)
				account = authorize("")
			}
			first := enable()
			if enable() != first {
				t.Fatal("duplicate activation rotated the generation")
			}
			turn("enabled", "active", 1, nil)
			client.request("DELETE", path, "", nil, nil, 204)
			client.request("DELETE", path, "", nil, nil, 204)
			turn("disabled", "removed", 1, nil)
			if enable() == first {
				t.Fatal("re-registration reused old generation")
			}
			turn("enabled", "again", 2, nil)
			if authorize != nil {
				turn("enabled", "reauthorized", 2, func() {
					account = authorize(account)
				})
				handler := s.handler(func() bool { return true })
				studioRequest(t, handler, "DELETE", connectorPath+"/"+account, "owner", nil, 204)
				turn("disabled", "revoked", 2, nil)
				client.request("POST", path, "", map[string]any{"activate": true, "agent_ids": []string{"reader"}}, &saved, 200)
				if saved.Status != "needs_oauth" || saved.OAuthConnection != "" {
					t.Fatal(saved)
				}
				return
			}
			// The user granted this server to the same agent again, but the old
			// proposal must not be dispatched using the replacement registration.
			turn("enabled", "rotated", 2, func() {
				client.request("DELETE", path, "", nil, nil, 204)
				enable()
			})
		})
	}
}
