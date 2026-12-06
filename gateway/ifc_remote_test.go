package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type remoteProvenanceModel struct {
	providers.Loopback
	source string
}

func (m remoteProvenanceModel) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	wire, err := json.Marshal(req.Tools)
	if err != nil {
		return err
	}
	for _, private := range []string{"untrusted_output", "UntrustedOutput", "RemoteHTTP", "127.0.0.1", "CATALOG_HMAC"} {
		if strings.Contains(string(wire), private) {
			return errors.New("private remote tool metadata reached the model schema")
		}
	}
	last := req.Messages[len(req.Messages)-1]
	var call providers.ToolCall
	switch {
	case last.Role == api.User:
		if !slices.ContainsFunc(req.Tools, func(d providers.ToolDefinition) bool {
			return d.Name == m.source && d.UntrustedOutput && d.RemoteHTTP == (m.source == "read_catalog")
		}) {
			return errors.New("registered source metadata lost")
		}
		call = providers.ToolCall{ID: "read", Name: m.source, Arguments: "{}"}
	case last.ToolCallID == "read":
		if len(last.Parts) == 0 || !strings.Contains(last.Parts[0].Text, "authorized product") ||
			!strings.Contains(last.Parts[0].Text, "<lamp_untrusted_data_") || !strings.Contains(last.Parts[0].Text, `source="`+m.source+`"`) {
			return errors.New("remote output was not marked in the projected context")
		}
		call = providers.ToolCall{ID: "follow", Name: "read_catalog", Arguments: `{"url":"https://other.invalid/details"}`}
	case last.ToolCallID == "follow":
		return emit(providers.ChatDelta{Text: "Done.", FinishReason: "stop"})
	default:
		return errors.New("unexpected model input")
	}
	return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{call}, FinishReason: "tool_calls"})
}

func TestRemoteToolProvenanceThroughAppGateway(t *testing.T) {
	for _, source := range []string{"mcp_catalog__lookup", "read_catalog"} {
		t.Run(source, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const appID, agent = "catalog", "reader"
			keys, err := identity.NewDevelopmentAuthorities()
			if err != nil {
				t.Fatal(err)
			}
			var lists, mcpCalls, httpCalls atomic.Int32
			server := newMCPCatalogServer(t, &lists, &mcpCalls)
			local, err := configuredMCP(Config{MCP: []MCPConfig{{
				Name: "catalog", Transport: "streamable_http", URL: server.URL,
				Grants:      []MCPGrant{{TenantID: "app." + appID, UserID: "account", Tools: []string{"lookup"}}},
				ToolEffects: map[string]api.SideEffectClass{"lookup": api.ReadOnly}, UntrustedTools: []string{"lookup"},
			}}}, operationalTools{})
			if err != nil {
				t.Fatal(err)
			}
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				httpCalls.Add(1)
				if r.Method != http.MethodPost || r.Header.Get("X-Lamp-Agent-Passport") == "" || r.Header.Get("X-Lamp-Signature-256") == "" {
					t.Error("missing signed dispatch")
				}
				fmt.Fprint(w, `{"data":"authorized product"}`)
			}))
			t.Cleanup(endpoint.Close)
			tools, err := newBusinessTools(BusinessToolConfig{Endpoints: []BusinessEndpoint{{
				URL: endpoint.URL, AllowedApps: []string{appID}, AllowedAgents: []string{agent}, MinimumEffect: api.ReadOnly,
				UntrustedOutput: true, Secrets: map[string]string{"CATALOG_HMAC": "CATALOG_KEY"},
			}}}, keys[identity.Runtime], func(string) string { return "fixture" })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { tools.bridge.Close() })
			f := newRemoteAppFixture(t, ctx, appID, agent, keys[identity.Runtime], tools, local, remoteProvenanceModel{source: source})
			spec := api.RemoteToolSpec{
				Name: "read_catalog", Description: "Read product details", Type: api.RemoteHTTP, EndpointURL: endpoint.URL,
				SigningSecret: "CATALOG_HMAC", SideEffectClass: api.ReadOnly, UntrustedOutput: true,
				ParametersSchema: json.RawMessage(`{"type":"object","properties":{"url":{"type":"string"}},"additionalProperties":false}`),
			}
			v := registry.Version{SystemPrompt: "Read product details.", RemoteTools: []api.RemoteToolSpec{spec}, ToolPolicy: registry.ToolPolicy{AllowedMCPServers: []string{"catalog"}}}
			f.call("/agents", f.appKey, "publisher", "publisher", createAgent{ID: agent, Visibility: registry.Public, Archetype: registry.TaskSpecialist, Version: v}, http.StatusCreated)
			msg := map[string]any{"external_session_key": "room", "external_message_id": "first", "upsert_session": true, "text": "Look up the catalog.", "topology": "DIRECT"}
			var rec store.IngressReceipt
			if err := json.Unmarshal(f.call("/agents/"+agent+"/messages", f.appKey, "account", "account", msg, http.StatusAccepted), &rec); err != nil || rec.RunID == "" {
				t.Fatal("missing run", err)
			}
			paused := f.waitStatus(rec.RunID, store.RunWaitingApproval)
			if paused.Interaction == nil || paused.Interaction.RiskReason != api.IFCEgressReason || paused.Interaction.CallID != "follow" ||
				!paused.TaintState.IsTainted || !slices.Contains(paused.TaintState.TaintSources, source) {
				t.Fatal("dynamic HTTP destination did not trigger the expected scoped review")
			}
			decision := store.InteractionDecision{InteractionID: paused.Interaction.InteractionID, CallID: "follow", Decision: store.Reject}
			f.call("/runs/"+rec.RunID+"/hitl", f.appKey, "account", "account", decision, http.StatusOK)
			f.waitStatus(rec.RunID, store.RunCompleted)
			if mcpCalls.Load()+httpCalls.Load() != 1 || (httpCalls.Load() == 1) != (source == "read_catalog") {
				t.Fatalf("expected only the initial read, got MCP=%d HTTP=%d", mcpCalls.Load(), httpCalls.Load())
			}
		})
	}
}
