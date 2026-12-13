package gateway

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type issueAssistant struct{ providers.Loopback }

func (issueAssistant) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	last := req.Messages[len(req.Messages)-1]
	if last.Role != api.User {
		return emit(providers.ChatDelta{Text: "Finished.", FinishReason: "stop"})
	}
	const args = `{"owner":"fixture","repo":"project","title":"Follow up","body":"Review"}`
	call := providers.ToolCall{ID: "issue", Name: "github_create_issue", Arguments: args}
	if strings.Contains(last.Parts[0].Text, "nested") {
		call.Name = "run_tool_script"
		call.Arguments = fmt.Sprintf(`{"script":%q}`, "return tools.github_create_issue("+args+")")
	}
	return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{call}, FinishReason: "tool_calls"})
}

func TestConnectorMutationThroughAgentAPI(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var writes atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/repos/fixture/project/issues" || r.Header.Get("Authorization") != "Bearer fixture-bearer" {
			t.Error("incorrect destination, operation or credential")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		writes.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":73}`)
	}))
	defer provider.Close()

	ctx := t.Context()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	repo := store.NewPostgres(db)
	if _, _, err := repo.EnsureDot(ctx, studioOwner); err != nil {
		t.Fatal(err)
	}
	const tool = "github_create_issue"
	s := &service{roles: Roles{Harness: true}, db: db, repo: repo, runs: repo, workbenchHistory: repo,
		agents: registry.NewPostgres(db), runtimeAuthority: keys[identity.Runtime],
		config: Config{Storage: StorageConfig{Driver: "postgres"}, Connectors: []ConnectorOAuthConfig{{
			Provider: "github", ClientID: "fixture", ClientSecretEnv: "TEST_GITHUB_SECRET", BaseURL: provider.URL,
			RedirectURL: "https://fixture.example/v1/connectors/github/callback", Scopes: []string{"repo"},
		}}},
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	t.Setenv("TEST_GITHUB_SECRET", "fixture-client-secret")
	if err := s.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	account, err := s.connectorVault.storage.put(ctx, studioOwner, "github", "work", connectorGrant{}, []string{"repo"}, connectorTokens{Access: "fixture-bearer"})
	if err != nil {
		t.Fatal(err)
	}
	js, err := codemode.New(codemode.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := engine.Config{Store: repo, Durable: repo, Agents: s.agents, Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(),
		Tools: operationalTools{connectors: newConnectorTools(s.connectorVault)}, CodeMode: js, RunPollInterval: 15 * time.Millisecond,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return issueAssistant{}, nil },
	}
	cfg.Primary.ToolNames = append(cfg.Primary.ToolNames, tool)
	cfg.Worker.ToolNames = append(cfg.Worker.ToolNames, tool)
	s.configureRunIdentity(&cfg)
	s.kernel, err = engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.kernel.Close()
	s.roles.Gateway, s.access = true, studioAccess()
	h := httptest.NewServer(s.handler(func() bool { return true }))
	defer h.Close()
	client := splitAgentClient{t, h.URL + agentAPIPrefix, "owner"}
	client.request("POST", "/agents", "", createAgent{ID: "issue-review", Visibility: registry.Private, Archetype: registry.Companion, Version: registry.Version{
		SystemPrompt: "Manage issues.", HarnessDefaults: registry.HarnessDefaults{CodeModeEnabled: true},
		ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{tool, "run_tool_script"}, ConnectorScopes: map[string][]string{"github": {"repo"}}},
	}}, nil, 201)
	wait := func(path string, want store.RunStatus) store.Run {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			var run store.Run
			client.request("GET", path, "", nil, &run, 200)
			if run.Status == want {
				return run
			}
			if time.Now().After(deadline) || run.Status != store.RunQueued && run.Status != store.RunRunning {
				t.Fatalf("wanted %s, got %s (%s)", want, run.Status, run.LastError)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	for _, tc := range []struct{ mode, decision string }{{"direct", store.Reject}, {"nested", store.Approve}} {
		var receipt agentRunReceipt
		client.request("POST", "/agents/issue-review/messages", tc.mode, map[string]string{"text": tc.mode + " issue"}, &receipt, 202)
		path := "/runs/" + receipt.Run
		i := wait(path, store.RunWaitingApproval).Interaction
		if i == nil {
			t.Fatalf("%s approval missing interaction", tc.mode)
		}
		// This companion's second turn can inherit untrusted tool history
		// from the first. That decision still names the exact inner call.
		if i.ToolName != tool || (i.RiskReason != "external_mutation" && !api.IsIFCReason(i.RiskReason)) || writes.Load() != 0 {
			t.Fatalf("%s approval tool=%s reason=%s provider writes=%d", tc.mode, i.ToolName, i.RiskReason, writes.Load())
		}
		client.request("POST", path+"/hitl", "", store.InteractionDecision{InteractionID: i.InteractionID, CallID: i.CallID, Decision: tc.decision}, nil, 200)
		wait(path, store.RunCompleted)
	}
	if writes.Load() != 1 {
		t.Fatalf("expected one approved provider write, got %d", writes.Load())
	}
	// A pending approval predates a sign-in to a different account under
	// the very same label. Its dispatch must fail before any provider I/O.
	var receipt agentRunReceipt
	client.request("POST", "/agents/issue-review/messages", "rotated", map[string]string{"text": "new issue"}, &receipt, 202)
	path := "/runs/" + receipt.Run
	i := wait(path, store.RunWaitingApproval).Interaction
	if i == nil || i.ToolName != tool {
		t.Fatal("missing account rotation approval")
	}
	replacement, err := s.connectorVault.storage.put(ctx, studioOwner, "github", "work", connectorGrant{active: account.ID}, []string{"repo"}, connectorTokens{Access: "fixture-bearer"})
	if err != nil || replacement.ID == account.ID {
		t.Fatalf("authorization did not create a new binding: %v", err)
	}
	client.request("POST", path+"/hitl", "", store.InteractionDecision{InteractionID: i.InteractionID, CallID: i.CallID, Decision: store.Approve}, nil, 200)
	wait(path, store.RunCompleted)
	if writes.Load() != 1 {
		t.Fatal("stale approval was dispatched using the replacement account")
	}
}
