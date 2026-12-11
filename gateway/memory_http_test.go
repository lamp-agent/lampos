package gateway

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

const studioPath = agentAPIPrefix + "/memory"

var (
	studioOwner       = api.Scope{TenantID: "tenant-a", UserID: "alice"}
	studioOtherTenant = api.Scope{TenantID: "tenant-b", UserID: "alice"}
	studioOtherUser   = api.Scope{TenantID: "tenant-a", UserID: "bob"}
)

func studioAccess() *access {
	return &access{keys: []credentials{
		{owner: studioOwner, digest: sha256.Sum256([]byte("owner"))},
		{owner: studioOtherTenant, digest: sha256.Sum256([]byte("other-tenant"))},
		{owner: studioOtherUser, digest: sha256.Sum256([]byte("other-user"))},
	}}
}

func studioTestGateway(t *testing.T, split bool) (http.Handler, *store.Memory) {
	t.Helper()
	mem := store.NewMemory()
	edge := &service{roles: Roles{Gateway: true, Harness: !split}, access: studioAccess(), repo: mem}
	if split {
		secret := strings.Repeat("s", 32)
		runtime := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: mem, internalToken: secret}
		back := httptest.NewServer(runtime.handler(func() bool { return true }))
		t.Cleanup(back.Close)
		brain, err := newBrainClient(back.URL, secret)
		if err != nil {
			t.Fatal(err)
		}
		edge.brain = brain
		edge.repo = nil
	}
	t.Cleanup(edge.close)
	return edge.handler(func() bool { return true }), mem
}

func studioRequest(t *testing.T, h http.Handler, method, path, token string, body any, status int) *httptest.ResponseRecorder {
	t.Helper()
	var input []byte
	if body != nil {
		var err error
		input, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	return requestAPI(t, h, method, path, token, string(input), "", status)
}

func studioJSON[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var result T
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode %s: %v", rec.Body, err)
	}
	return result
}

type studioTestCore struct {
	Scope      string            `json:"scope"`
	AgentID    string            `json:"agent_id"`
	Content    string            `json:"content"`
	Version    int               `json:"version"`
	TokenCount int               `json:"token_count"`
	MaxTokens  int               `json:"max_tokens"`
	Slots      map[string]string `json:"core_slots"`
}

func TestMemoryStudioCore(t *testing.T) {
	for _, mode := range []string{"local", "split"} {
		t.Run(mode, func(t *testing.T) {
			h, _ := studioTestGateway(t, mode == "split")
			testStudioCore(t, h)
		})
	}
}

func testStudioCore(t *testing.T, h http.Handler) {
	t.Helper()
	path := studioPath + "/core"
	studioRequest(t, h, "GET", path, "", nil, 401)
	empty := studioJSON[studioTestCore](t, studioRequest(t, h, "GET", path, "owner", nil, 200))
	if empty.Scope != harness.UserGlobal || empty.Content != "" || empty.Version != 0 || empty.MaxTokens != 4096 || len(empty.Slots) != 5 {
		t.Fatalf("empty core: %+v", empty)
	}
	studioRequest(t, h, "PUT", path, "owner", map[string]any{"expected_version": 1, "content": "new"}, 409)
	first := studioJSON[studioTestCore](t, studioRequest(t, h, "PUT", path, "owner", map[string]any{
		"expected_version": 0,
		"core_slots":       map[string]string{"identity": "Alice", "active_projects": "LampOS"},
	}, 200))
	if first.Version != 1 || first.Slots["identity"] != "Alice" || first.Slots["active_projects"] != "LampOS" || first.TokenCount < 1 {
		t.Fatalf("created core: %+v", first)
	}
	for _, version := range []int{0, 2} {
		studioRequest(t, h, "PUT", path, "owner", map[string]any{"expected_version": version, "content": "stale"}, 409)
	}
	next := studioJSON[studioTestCore](t, studioRequest(t, h, "PUT", path, "owner", map[string]any{
		"expected_version": 1, "content": "# Identity\nAlice\n\n# Communication Style\nConcise",
	}, 200))
	if next.Version != 2 || next.Slots["identity"] != "Alice" || next.Slots["communication_style"] != "Concise" {
		t.Fatalf("legacy core: %+v", next)
	}
	for _, bad := range []string{"", strings.Repeat("x", 4097), strings.Repeat("界", 1366)} {
		studioRequest(t, h, "PUT", path, "owner", map[string]string{"content": bad}, 400)
	}
	requestAPI(t, h, "PUT", path, "owner", "{\"content\":\""+string([]byte{0xff})+"\"}", "", 400)
	content := strings.Repeat("x", 4096)
	max := studioJSON[studioTestCore](t, studioRequest(t, h, "PUT", path, "owner", map[string]string{"content": content}, 200))
	if max.Version != 3 || max.Content != content {
		t.Fatalf("unconditional boundary write has version %d and %d bytes", max.Version, len(max.Content))
	}
	studioRequest(t, h, "GET", path+"?agent_id=INVALID!", "owner", nil, 400)
	agentCore := studioJSON[studioTestCore](t, studioRequest(t, h, "PUT", path, "owner", map[string]string{
		"agent_id": api.DefaultAgentID, "content": "# Constraints\nWork locally",
	}, 200))
	if agentCore.Version != 1 || agentCore.Scope != harness.AgentScoped || agentCore.AgentID != api.DefaultAgentID || agentCore.Slots["constraints"] != "Work locally" {
		t.Fatalf("agent core: %+v", agentCore)
	}
	readBack := studioJSON[studioTestCore](t, studioRequest(t, h, "GET", path+"?agent_id="+api.DefaultAgentID, "owner", nil, 200))
	if readBack.Content != agentCore.Content || readBack.Version != agentCore.Version {
		t.Fatalf("agent core read: %+v", readBack)
	}
	for _, token := range []string{"other-user", "other-tenant"} {
		foreign := studioJSON[studioTestCore](t, studioRequest(t, h, "GET", path, token, nil, 200))
		if foreign.Version != 0 || foreign.Content != "" {
			t.Fatalf("foreign core: %+v", foreign)
		}
	}
}

func TestMemoryStudioConcurrentCreate(t *testing.T) {
	h, _ := studioTestGateway(t, false)
	var writers sync.WaitGroup
	statuses := make(chan int, 8)
	for range cap(statuses) {
		writers.Add(1)
		go func() {
			defer writers.Done()
			req := httptest.NewRequest("PUT", studioPath+"/core", strings.NewReader(`{"expected_version":0,"content":"profile"}`))
			req.Header.Set("Authorization", "Bearer owner")
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			statuses <- rec.Code
		}()
	}
	writers.Wait()
	close(statuses)
	writes := 0
	for status := range statuses {
		switch status {
		case 200:
			writes++
		case 409:
		default:
			t.Errorf("unexpected HTTP %d", status)
		}
	}
	if writes != 1 {
		t.Fatalf("version-zero writes succeeded %d times", writes)
	}
}

func TestMemoryStudioMarkdownRoundTrip(t *testing.T) {
	h, _ := studioTestGateway(t, true)
	const markdown = "# Identity\nI build tools\n# Preferences\nUse Go\n# Active Projects\nLampOS\n# Communication Style\nConcise\n# Constraints\nLocal only"
	path := studioPath + "/core"
	for _, format := range []string{"user_md", "soul_md"} {
		t.Run(format, func(t *testing.T) {
			start := studioJSON[studioTestCore](t, studioRequest(t, h, "POST", path+"/import", "owner",
				map[string]string{"format": format, "content": markdown}, 200))
			exported := studioJSON[struct {
				Format   string `json:"format"`
				Filename string `json:"filename"`
				Markdown string `json:"markdown"`
				Version  int    `json:"version"`
			}](t, studioRequest(t, h, "GET", path+"/export?format="+format, "owner", nil, 200))
			wantFile := "USER.md"
			if format == "soul_md" {
				wantFile = "SOUL.md"
			}
			if exported.Format != format || exported.Version != start.Version || exported.Filename != wantFile ||
				!strings.Contains(exported.Markdown, "# ") || !strings.Contains(exported.Markdown, "Local only") {
				t.Fatalf("exported core: %+v", exported)
			}
			roundTrip := studioJSON[studioTestCore](t, studioRequest(t, h, "POST", path+"/import", "owner",
				map[string]string{"format": format, "agent_id": api.DefaultAgentID, "content": exported.Markdown}, 200))
			for key, want := range map[string]string{
				"identity": "I build tools", "preferences": "Use Go", "active_projects": "LampOS",
				"communication_style": "Concise", "constraints": "Local only",
			} {
				if start.Slots[key] != want || roundTrip.Slots[key] != want {
					t.Errorf("%s: imported %q and round-tripped %q, want %q", key, start.Slots[key], roundTrip.Slots[key], want)
				}
			}
		})
	}
	aliased := studioJSON[studioTestCore](t, studioRequest(t, h, "POST", path+"/import", "owner",
		map[string]string{"format": "soul_md", "content": "# Role\nAssistant\n# Rules\nStay local"}, 200))
	if aliased.Slots["identity"] != "Assistant" || aliased.Slots["constraints"] != "Stay local" {
		t.Fatalf("aliases: %+v", aliased.Slots)
	}
	studioRequest(t, h, "GET", path+"/export?format=unknown", "owner", nil, 400)
	for _, input := range []string{strings.Repeat("x", 4096), strings.Repeat("x", 16385)} {
		studioRequest(t, h, "POST", path+"/import", "owner", map[string]string{"format": "user_md", "content": input}, 400)
	}
}

type studioTestItem struct {
	ID         string  `json:"id"`
	Scope      string  `json:"scope"`
	AgentID    string  `json:"agent_id"`
	Kind       string  `json:"kind"`
	Fact       string  `json:"fact"`
	Salience   float64 `json:"salience"`
	ValidFrom  string  `json:"valid_from"`
	IngestedAt string  `json:"ingested_at"`
}

func createStudioItem(t *testing.T, h http.Handler, token, fact, kind, scope, agent string, salience int) studioTestItem {
	t.Helper()
	return studioJSON[studioTestItem](t, studioRequest(t, h, "POST", studioPath+"/items", token, map[string]any{
		"fact": fact, "kind": kind, "scope": scope, "agent_id": agent, "salience": salience,
	}, 201))
}

func listStudioItems(t *testing.T, h http.Handler, token, query string) []studioTestItem {
	t.Helper()
	return studioJSON[struct {
		Items []studioTestItem `json:"items"`
	}](t, studioRequest(t, h, "GET", studioPath+"/items"+query, token, nil, 200)).Items
}

func testStudioItems(t *testing.T, h http.Handler) (studioTestItem, string) {
	t.Helper()
	path := studioPath + "/items"
	const fact = "Alice prefers cobalt"
	created := createStudioItem(t, h, "owner", fact, "FACT", harness.UserGlobal, "", 21)
	procedure := createStudioItem(t, h, "owner", "Compile LampOS", harness.MemoryProcedural, harness.AgentScoped, api.DefaultAgentID, -1)
	if created.ID == "" || created.Kind != harness.MemorySemantic || created.Scope != harness.UserGlobal || created.Salience != 10 ||
		created.ValidFrom == "" || created.IngestedAt == "" || created.Fact != fact || procedure.Salience != 1 || procedure.AgentID != api.DefaultAgentID {
		t.Fatalf("created items: %+v, %+v", created, procedure)
	}
	for query, want := range map[string]string{"?q=COBALT": created.ID, "?kind=FACT": created.ID, "?kind=PROCEDURAL": procedure.ID} {
		items := listStudioItems(t, h, "owner", query)
		if len(items) != 1 || items[0].ID != want {
			t.Fatalf("query %s: %+v", query, items)
		}
	}
	for _, token := range []string{"other-user", "other-tenant"} {
		items := listStudioItems(t, h, token, "")
		if items == nil || len(items) != 0 {
			t.Fatalf("foreign items: %+v", items)
		}
		studioRequest(t, h, "DELETE", path+"/"+created.ID, token, nil, 404)
	}
	for _, body := range []map[string]string{
		{"fact": " "}, {"fact": strings.Repeat("x", 2049)}, {"fact": "Invalid", "kind": "unknown"},
		{"fact": "Invalid", "scope": harness.AgentScoped}, {"fact": "Invalid", "scope": harness.UserGlobal, "agent_id": api.DefaultAgentID},
	} {
		studioRequest(t, h, "POST", path, "owner", body, 400)
	}
	return created, path
}

func TestMemoryStudioItemsAndLumiRecall(t *testing.T) {
	h, mem := studioTestGateway(t, true)
	created, path := testStudioItems(t, h)
	dot, _, err := mem.EnsureDot(t.Context(), studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	recall := func(want int) {
		t.Helper()
		facts, err := mem.SearchAgent(t.Context(), studioOwner, dot.ID, api.DefaultAgentID, true, "cobalt")
		if err != nil || len(facts) != want || want == 1 && facts[0].ID != created.ID {
			t.Fatalf("Lumi recall: %+v, %v", facts, err)
		}
	}
	recall(1)
	studioRequest(t, h, "DELETE", path+"/"+created.ID, "owner", nil, 204)
	recall(0)
	studioRequest(t, h, "DELETE", path+"/"+created.ID, "owner", nil, 404)
	if items := listStudioItems(t, h, "owner", "?q=cobalt"); items == nil || len(items) != 0 {
		t.Fatalf("deleted memory in listing: %+v", items)
	}
}

type studioTestGraph struct {
	Entities []store.MemoryGraphEntity `json:"entities"`
	Edges    []store.MemoryGraphEdge   `json:"edges"`
}

func TestMemoryStudioGraphAndConsolidation(t *testing.T) {
	h, mem := studioTestGateway(t, false)
	const fact = "Shared project is Polaris"
	first := createStudioItem(t, h, "owner", fact, "FACT", harness.UserGlobal, "", 3)
	second := createStudioItem(t, h, "owner", fact, "SEMANTIC", harness.UserGlobal, "", 9)
	createStudioItem(t, h, "other-tenant", fact, "SEMANTIC", harness.UserGlobal, "", 6)
	graph := func(token, query string) studioTestGraph {
		t.Helper()
		return studioJSON[studioTestGraph](t, studioRequest(t, h, "GET", studioPath+"/graph"+query, token, nil, 200))
	}
	before := graph("owner", "?q=polaris")
	if len(before.Entities) != 2 || len(before.Edges) != 2 {
		t.Fatalf("graph: %+v", before)
	}
	for _, edge := range before.Edges {
		if edge.Fact != fact || !slices.ContainsFunc(before.Entities, func(e store.MemoryGraphEntity) bool { return e.ID == edge.SourceEntityID }) ||
			!slices.ContainsFunc(before.Entities, func(e store.MemoryGraphEntity) bool { return e.ID == edge.TargetEntityID }) {
			t.Fatalf("edge: %+v", edge)
		}
	}
	foreign := graph("other-user", "")
	if foreign.Entities == nil || foreign.Edges == nil || len(foreign.Entities)+len(foreign.Edges) != 0 {
		t.Fatalf("foreign graph: %+v", foreign)
	}
	for _, want := range []int{1, 0} {
		got := studioJSON[struct {
			Status       string `json:"status"`
			Consolidated int    `json:"consolidated"`
		}](t, studioRequest(t, h, "POST", studioPath+"/consolidate", "owner", nil, 200))
		if got.Status != "completed" || got.Consolidated != want {
			t.Fatalf("consolidation: %+v", got)
		}
	}
	dot, _, err := mem.EnsureDot(t.Context(), studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	facts, err := mem.SearchAgent(t.Context(), studioOwner, dot.ID, api.DefaultAgentID, true, "Polaris")
	if err != nil || len(facts) != 1 || facts[0].ID != first.ID && facts[0].ID != second.ID ||
		len(graph("owner", "").Edges) != 1 || len(listStudioItems(t, h, "other-tenant", "")) != 1 {
		t.Fatalf("facts after consolidation: %+v, %v", facts, err)
	}
	studioRequest(t, h, "DELETE", studioPath+"/items/"+facts[0].ID, "owner", nil, 204)
	if after := graph("owner", ""); len(after.Edges) != 0 {
		t.Fatalf("deleted memory in graph: %+v", after)
	}
}

func TestMemoryStudioDiscoveryUnconfigured(t *testing.T) {
	h, _ := studioTestGateway(t, false)
	for _, check := range []struct {
		path, token, want string
	}{
		{"/v1/auth/oidc/providers", "", `{"providers":[]}`},
		{"/v1/connectors", "owner", `{"connections":[],"providers":["github","google","slack","linear","notion"],"configured_providers":[]}`},
		{"/v1/orgs", "owner", `{"enabled":false,"items":[]}`},
	} {
		rec := studioRequest(t, h, "GET", check.path, check.token, nil, 200)
		want := map[string]any{}
		if err := json.Unmarshal([]byte(check.want), &want); err != nil {
			t.Fatal(err)
		}
		got := studioJSON[map[string]any](t, rec)
		a, _ := json.Marshal(got)
		b, _ := json.Marshal(want)
		if string(a) != string(b) {
			t.Errorf("%s returned %s, want %s", check.path, a, b)
		}
		if check.path == "/v1/auth/oidc/providers" && rec.Header().Get("Cache-Control") != "no-store" {
			t.Error("OIDC discovery must disable caching")
		}
	}
	path := agentAPIPrefix + "/channels"
	studioRequest(t, h, "GET", path, "", nil, 401)
	channels := studioJSON[struct {
		Channels []json.RawMessage `json:"channels"`
		Catalog  []struct {
			Provider   string `json:"provider"`
			Configured bool   `json:"configured"`
		} `json:"catalog"`
	}](t, studioRequest(t, h, "GET", path, "owner", nil, 200))
	var providers []string
	for _, channel := range channels.Catalog {
		providers = append(providers, channel.Provider)
		if channel.Configured {
			t.Errorf("unconfigured provider marked configured: %+v", channel)
		}
	}
	slices.Sort(providers)
	if channels.Channels == nil || len(channels.Channels) != 0 ||
		!slices.Equal(providers, []string{"discord", "email", "feishu", "slack", "telegram", "whatsapp"}) {
		t.Fatalf("channel catalog: %+v", channels)
	}
}

func TestMemoryModeTriggerCRUD(t *testing.T) {
	mem := store.NewMemory()
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: mem, access: studioAccess(),
		config: Config{Storage: StorageConfig{Driver: "memory"}}}
	if err := s.initPulses(t.Context(), slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	h := s.handler(func() bool { return true })
	_, session, err := mem.EnsureDot(t.Context(), studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	path := agentAPIPrefix + "/triggers"
	spec := pulse.Spec{SessionID: session.ID, AgentID: api.DefaultAgentID, Kind: pulse.EventStream, Instruction: "Summarize new events"}
	created := studioRequest(t, h, "POST", path, "owner", spec, 201)
	trigger := studioJSON[pulse.Trigger](t, created)
	if trigger.ID == "" || trigger.Revision != 1 || created.Header().Get("ETag") != `"1"` {
		t.Fatalf("created trigger: %+v", trigger)
	}
	item := path + "/" + trigger.ID
	studioRequest(t, h, "GET", item, "owner", nil, 200)
	for _, token := range []string{"other-tenant", "other-user"} {
		studioRequest(t, h, "GET", item, token, nil, 404)
		studioRequest(t, h, "POST", path, token, spec, 404)
	}
	list := func(want int) {
		t.Helper()
		got := studioJSON[[]pulse.Trigger](t, studioRequest(t, h, "GET", path+"?session_id="+url.QueryEscape(session.ID), "owner", nil, 200))
		if got == nil || len(got) != want {
			t.Fatalf("trigger list: %+v", got)
		}
	}
	list(1)
	spec.Instruction = "Updated instruction"
	mutate := func(method, match string, want int) *httptest.ResponseRecorder {
		t.Helper()
		raw, err := json.Marshal(spec)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(method, item, strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer owner")
		req.Header.Set("Content-Type", "application/json")
		if match != "" {
			req.Header.Set("If-Match", match)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s with If-Match %s: HTTP %d, want %d. %s", method, item, match, rec.Code, want, rec.Body)
		}
		return rec
	}
	mutate("PUT", "", 428)
	mutate("PUT", `"7"`, 412)
	newTrigger := studioJSON[pulse.Trigger](t, mutate("PUT", `"1"`, 200))
	if newTrigger.Revision != 2 || newTrigger.Instruction != spec.Instruction {
		t.Fatalf("updated trigger: %+v", newTrigger)
	}
	mutate("DELETE", `"1"`, 412)
	studioRequest(t, h, "POST", item+"/events", "owner", pulse.Event{
		ExternalEventID: "first", Payload: json.RawMessage(`{}`),
	}, 503)
	mutate("DELETE", `"2"`, 204)
	list(0)
}

func TestMemoryStudioPostgres(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL Memory Studio")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	repo := store.NewPostgres(db)
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, db: db, access: studioAccess()}
	h := s.handler(func() bool { return true })
	testStudioCore(t, h)
	created, path := testStudioItems(t, h)
	dot, _, err := repo.EnsureDot(t.Context(), studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	const entitySQL = `INSERT INTO memory_entities (dot_id, scope, canonical_name, entity_type, normalized_name)
		VALUES ($1, 'USER_GLOBAL', $2, 'CONCEPT', lower($2)) RETURNING id`
	var source, target string
	if err := db.QueryRowContext(t.Context(), entitySQL, dot.ID, "Palette").Scan(&source); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(t.Context(), entitySQL, dot.ID, "Cobalt").Scan(&target); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), `
		INSERT INTO memory_edges (dot_id, scope, source_entity_id, target_entity_id, relation, fact)
		VALUES ($1, 'USER_GLOBAL', $2, $3, 'includes', 'Palette includes cobalt')`, dot.ID, source, target); err != nil {
		t.Fatal(err)
	}
	graphPath := studioPath + "/graph?q=cobalt"
	graph := studioJSON[studioTestGraph](t, studioRequest(t, h, "GET", graphPath, "owner", nil, 200))
	if len(graph.Entities) != 2 || len(graph.Edges) != 1 || graph.Edges[0].SourceEntityID != source || graph.Edges[0].TargetEntityID != target {
		t.Fatalf("owned SQL graph: %+v", graph)
	}
	for _, token := range []string{"other-user", "other-tenant"} {
		graph := studioJSON[studioTestGraph](t, studioRequest(t, h, "GET", graphPath, token, nil, 200))
		if graph.Entities == nil || graph.Edges == nil || len(graph.Entities)+len(graph.Edges) != 0 {
			t.Fatalf("foreign SQL graph: %+v", graph)
		}
	}
	duplicate := createStudioItem(t, h, "owner", created.Fact, created.Kind, created.Scope, "", 4)
	studioRequest(t, h, "POST", studioPath+"/consolidate", "owner", nil, 200)
	active := listStudioItems(t, h, "owner", "?q=cobalt")
	if len(active) != 1 || active[0].ID != duplicate.ID && active[0].ID != created.ID {
		t.Fatalf("consolidated SQL memories: %+v", active)
	}
	studioRequest(t, h, "DELETE", path+"/"+active[0].ID, "owner", nil, 204)
	if items := listStudioItems(t, h, "owner", "?q=cobalt"); len(items) != 0 {
		t.Fatalf("deleted SQL memory: %+v", items)
	}
	tenant := sha256.Sum256([]byte(studioOwner.TenantID))
	if _, err := db.ExecContext(t.Context(), "UPDATE users SET erasing=true WHERE tenant_id=$1 AND subject=$2", tenant[:], studioOwner.UserID); err != nil {
		t.Fatal(err)
	}
	if core := studioJSON[studioTestCore](t, studioRequest(t, h, "GET", studioPath+"/core", "owner", nil, 200)); core.Version != 0 {
		t.Fatalf("erasing owner exposed a core block: %+v", core)
	}
	if graph := studioJSON[studioTestGraph](t, studioRequest(t, h, "GET", graphPath, "owner", nil, 200)); len(graph.Entities)+len(graph.Edges) != 0 {
		t.Fatalf("erasing owner exposed a graph: %+v", graph)
	}
	studioRequest(t, h, "PUT", studioPath+"/core", "owner", map[string]string{"content": "erasure in progress"}, 404)
}
