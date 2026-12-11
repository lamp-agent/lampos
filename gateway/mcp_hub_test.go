package gateway

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	extstore "github.com/lamp-agent/lampos/pkg/plugin/extension/store"
)

var mcpHubTestOwner = api.Scope{TenantID: "tenant-a", UserID: "alice"}

func mcpHubTestHandler(s *service) http.Handler {
	s.roles.Gateway = true
	s.access = &access{keys: []credentials{
		{mcpHubTestOwner, sha256.Sum256([]byte("alice-token"))},
		{api.Scope{TenantID: "tenant-a", UserID: "bob"}, sha256.Sum256([]byte("bob-token"))},
		{api.Scope{TenantID: "tenant-b", UserID: "alice"}, sha256.Sum256([]byte("other-token"))},
	}}
	mux := http.NewServeMux()
	s.mountInteractiveAPI(mux)
	return mux
}

func mcpHubRequest(t *testing.T, h http.Handler, token, serverID, body string, want int) []byte {
	t.Helper()
	method, path := http.MethodGet, agentAPIPrefix+"/mcp/catalog"
	if serverID != "" {
		method, path = http.MethodPost, path+"/"+serverID+"/install"
	}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s %s: HTTP %d, want %d: %s", method, path, rec.Code, want, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "sensitive-fixture") {
		t.Fatal("owner endpoint or configuration leaked")
	}
	return rec.Body.Bytes()
}

func mcpHubInstalled(t *testing.T, h http.Handler, token string) []string {
	t.Helper()
	var catalog struct {
		Servers []mcpHubEntry `json:"servers"`
	}
	if err := json.Unmarshal(mcpHubRequest(t, h, token, "", "", 200), &catalog); err != nil {
		t.Fatal(err)
	}
	var ids, installed []string
	for _, entry := range catalog.Servers {
		if entry.Name == "" || entry.Category == "" || entry.Transport == "" || entry.Description == "" || entry.RequiredEnv == nil || len(entry.Scopes) == 0 || entry.EndpointHint == "" {
			t.Fatalf("incomplete catalog entry %q", entry.ID)
		}
		ids = append(ids, entry.ID)
		if entry.Installed {
			installed = append(installed, entry.ID)
		}
	}
	if !slices.Equal(ids, []string{"github", "postgres", "notion", "linear", "slack", "filesystem", "playwright", "fetch", "sentry", "brave-search"}) {
		t.Fatalf("wrong catalog: %v", ids)
	}
	return installed
}

func TestMCPHubStandalone(t *testing.T) {
	s := &service{}
	h := mcpHubTestHandler(s)
	mcpHubRequest(t, h, "invalid", "", "", 401)
	mcpHubRequest(t, h, "invalid", "github", "", 401)
	mcpHubRequest(t, h, "alice-token", "missing", "", 404)
	for _, body := range []string{
		`{"endpoint":"https://sensitive-fixture:password@example.org/"}`, `{"endpoint":"https://example.org/?sensitive-fixture=1"}`,
		`{"endpoint":"https://example.org/mcp#sensitive-fixture"}`, `{"endpoint":"file:///sensitive-fixture"}`, `{"endpoint":"https://example.org/%0aheader"}`,
		`{"agent_ids":["../bad"]}`, `{"agent_ids":["dot-default","dot-default"]}`, `{"agent_ids":"x"}`, `{"token":"sensitive-fixture"}`, `{} {}`, `null`, strings.Repeat("x", 9000),
	} {
		mcpHubRequest(t, h, "alice-token", "github", body, 400)
	}
	mcpHubRequest(t, h, "alice-token", "github", `{"agent_ids":["sys.research"]}`, 403)
	mcpHubRequest(t, h, "alice-token", "github", `{"agent_ids":["another-agent"]}`, 403)
	if got := mcpHubInstalled(t, h, "alice-token"); len(got) != 0 {
		t.Fatal(got)
	}
	for range 2 {
		var entry mcpHubEntry
		b := mcpHubRequest(t, h, "alice-token", "github", `{"endpoint":"https://example.org/sensitive-fixture","agent_ids":["dot-default"]}`, 200)
		if err := json.Unmarshal(b, &entry); err != nil || entry.ID != "github" || !entry.Installed {
			t.Fatalf("wrong install receipt: %s", b)
		}
	}
	mcpHubRequest(t, h, "alice-token", "fetch", "", 200)
	records, err := s.standaloneMCP.ListMCP(t.Context(), mcpHubTestOwner)
	if err != nil || len(records) != 2 || !slices.ContainsFunc(records, func(r extstore.MCPRegistration) bool {
		return r.ServerID == "github" && r.Endpoint == "https://example.org/sensitive-fixture" && slices.Equal(r.AgentIDs, []string{"dot-default"})
	}) {
		t.Fatal("wrong persisted settings", err)
	}
	if got := mcpHubInstalled(t, h, "alice-token"); !slices.Equal(got, []string{"github", "fetch"}) {
		t.Fatal(got)
	}
	for _, other := range []string{"bob-token", "other-token"} {
		if got := mcpHubInstalled(t, h, other); len(got) != 0 {
			t.Fatal("owner isolation", got)
		}
	}
}

func TestMCPHubSplitExtensionInstall(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	internalToken := strings.Repeat("r", 32)
	runtime := &service{roles: Roles{Harness: true}, repo: db, agents: db.AgentRegistry(), extensions: extstore.NewMemory(), internalToken: internalToken}
	runtime.config.MCP = []MCPConfig{{Name: "github", URL: "https://example.org/sensitive-fixture", TokenEnv: "sensitive-fixture", Grants: []MCPGrant{{TenantID: mcpHubTestOwner.TenantID, UserID: mcpHubTestOwner.UserID, Tools: []string{"get"}}}}}
	if _, err := runtime.agents.Create(ctx, mcpHubTestOwner, registry.Definition{ID: "personal-companion", Visibility: registry.Public, Archetype: registry.Companion}, registry.Version{SystemPrompt: "Help the user."}); err != nil {
		t.Fatal(err)
	}
	scope := extension.Scope{TenantID: mcpHubTestOwner.TenantID, AgentID: "personal-companion"}
	if err := runtime.extensions.Install(ctx, scope, extension.Manifest{ID: "mcp.notion", Version: "1.0.0", Triggers: []extension.Trigger{{Source: "task", Transform: "input"}}}); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	runtime.mountBrain(mux)
	back := httptest.NewServer(mux)
	defer back.Close()
	brain, err := newBrainClient(back.URL, internalToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer brain.client.CloseIdleConnections()
	h := mcpHubTestHandler(&service{brain: brain})
	if got := mcpHubInstalled(t, h, "alice-token"); !slices.Equal(got, []string{"github", "notion"}) {
		t.Fatal(got)
	}
	if got := mcpHubInstalled(t, h, "bob-token"); len(got) != 0 {
		t.Fatalf("public agent's creator-only installations leaked: %v", got)
	}
	mcpHubRequest(t, h, "bob-token", "linear", `{"agent_ids":["personal-companion"]}`, 403)
	mcpHubRequest(t, h, "alice-token", "linear", `{"agent_ids":["personal-companion"]}`, 200)
	if got := mcpHubInstalled(t, h, "alice-token"); !slices.Equal(got, []string{"github", "notion", "linear"}) {
		t.Fatal(got)
	}
}

func TestMCPHubPostgres(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for durable MCP registrations")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	serve := func() http.Handler {
		return mcpHubTestHandler(&service{db: db, repo: store.NewPostgres(db), agents: registry.NewPostgres(db)})
	}
	mcpHubRequest(t, serve(), "alice-token", "postgres", `{"endpoint":"wss://example.org/sensitive-fixture","agent_ids":["dot-default"]}`, 200)
	mcpHubRequest(t, serve(), "alice-token", "postgres", `{"endpoint":"wss://example.org/sensitive-fixture","agent_ids":["dot-default"]}`, 200)
	if got := mcpHubInstalled(t, serve(), "alice-token"); !slices.Equal(got, []string{"postgres"}) {
		t.Fatal(got)
	}
	if got := mcpHubInstalled(t, serve(), "other-token"); len(got) != 0 {
		t.Fatal("cross-tenant registration", got)
	}
	agent := "mcp-test-agent"
	if _, err := registry.NewPostgres(db).Create(t.Context(), mcpHubTestOwner, registry.Definition{ID: agent, Visibility: registry.Private, Archetype: registry.Companion}, registry.Version{SystemPrompt: "Help the user."}); err != nil {
		t.Fatal(err)
	}
	if err := extstore.NewPostgres(db).Install(t.Context(), extension.Scope{TenantID: mcpHubTestOwner.TenantID, AgentID: agent}, extension.Manifest{ID: "mcp.slack", Version: "1.0.0", Triggers: []extension.Trigger{{Source: "task", Transform: "input"}}}); err != nil {
		t.Fatal(err)
	}
	if got := mcpHubInstalled(t, serve(), "alice-token"); !slices.Equal(got, []string{"postgres", "slack"}) {
		t.Fatal("durable extension not in catalog", got)
	}
	records, err := extstore.NewPostgres(db).ListMCP(t.Context(), mcpHubTestOwner)
	if err != nil || len(records) != 1 || records[0].Endpoint != "wss://example.org/sensitive-fixture" || !slices.Equal(records[0].AgentIDs, []string{"dot-default"}) {
		t.Fatal("durable MCP settings missing", err)
	}
}
