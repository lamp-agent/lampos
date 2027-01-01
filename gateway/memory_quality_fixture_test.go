package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/speculative"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

// The model only chooses the next tool and emits an acknowledgement. Neither
// the answer key nor database results are available to it. Capture both
// serialized requests so the test measures what the provider actually sees.
type qualityModel struct {
	mu                sync.Mutex
	action, arguments string
	requests          []qualityRequest
}

type qualityRequest struct {
	wire     string
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
}

func (m *qualityModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req qualityRequest
	var rawRequest json.RawMessage
	if r.URL.Path != "/v1/chat/completions" || json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&rawRequest) != nil ||
		json.Unmarshal(rawRequest, &req) != nil || len(req.Messages) == 0 {
		http.Error(w, "unexpected request", 400)
		return
	}
	req.wire = string(rawRequest)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, req)
	delta, finish := map[string]any{"content": "Checked."}, "stop"
	if len(m.requests) == 1 {
		delta = map[string]any{"tool_calls": []any{map[string]any{"index": 0, "id": "call_" + newUUID(), "type": "function",
			"function": map[string]string{"name": m.action, "arguments": m.arguments}}}}
		finish = "tool_calls"
	}
	raw, _ := json.Marshal(delta)
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, `data: {"model":"local","choices":[{"index":0,"delta":%s,"finish_reason":%q}]}

data: {"choices":[],"usage":{"prompt_tokens":30,"completion_tokens":4,"total_tokens":34}}

data: [DONE]

`, raw, finish)
}

// Observe the real local draft cache after it stores a rank set. There is
// no shared cache in this fixture, so an external lookup always misses.
type qualityRankProbe struct {
	*store.Postgres
	ready chan []byte
}

func (*qualityRankProbe) LoadMemoryRanks(context.Context, string) []byte { return nil }
func (p *qualityRankProbe) StoreMemoryRanks(ctx context.Context, _ string, data []byte, _ time.Duration) {
	select {
	case p.ready <- data:
	case <-ctx.Done():
	}
}

type qualityReader struct {
	memory.Postgres
	hits atomic.Int32
}

func (r *qualityReader) HybridSearch(ctx context.Context, s harness.Session, g bool, q memory.Query) ([]harness.Memory, error) {
	if q.LexicalIDs != nil {
		r.hits.Add(1)
	}
	return r.Postgres.HybridSearch(ctx, s, g, q)
}

type memoryQualityFixture struct {
	t           *testing.T
	db          *sql.DB
	repo        *store.Postgres
	reader      memory.Postgres
	model       *qualityModel
	owner       splitAgentClient
	ranks       *qualityRankProbe
	observed    *qualityReader
	nextPrewarm time.Time
}

func newQualityFixture(t *testing.T) *memoryQualityFixture {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise signed memory recall")
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	dsn = agentFixturePostgres(t, dsn)
	openDB := func() *sql.DB {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("open isolated postgres")
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := openDB()
	repo := store.NewPostgres(db)
	catalog := registry.NewPostgres(db)
	ctx := t.Context()
	for _, p := range []struct {
		owner      api.Scope
		id, policy string
	}{
		{studioOwner, "navigator", registry.GlobalAndAgent},
		{studioOwner, "archive", registry.AgentOnly},
		{studioOtherTenant, "tenant-peer", registry.GlobalAndAgent},
		{studioOtherUser, "user-peer", registry.GlobalAndAgent},
	} {
		if _, _, err := repo.EnsureDot(ctx, p.owner); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Create(ctx, p.owner, registry.Definition{ID: p.id, Archetype: registry.TaskSpecialist, Visibility: registry.Private},
			registry.Version{SystemPrompt: "Use memory for questions about saved facts.", MemoryPolicy: p.policy,
				ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"search_memory", "save_memory"}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Install(ctx, p.owner, p.id, registry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	capture := new(qualityModel)
	local := httptest.NewServer(capture)
	t.Cleanup(local.Close)
	model, err := openai.New(providers.Endpoint{Protocol: "openai-chat", BaseURL: local.URL + "/v1", Model: "local", MaxConcurrency: 2, Timeout: 10 * time.Second}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	storage := StorageConfig{Driver: "postgres"}
	rt := &service{db: db, config: Config{Storage: storage}, roles: Roles{Harness: true}, repo: repo, runs: repo, agents: catalog, workbenchHistory: repo, runtimeAuthority: keys[identity.Runtime]}
	reader := memory.Postgres{DB: db}
	probe := &qualityRankProbe{repo, make(chan []byte, 1)}
	observed := &qualityReader{Postgres: reader}
	cfg := engine.Config{
		Logger: slog.New(slog.DiscardHandler),
		Store:  repo, Durable: repo, Agents: catalog, RuntimeID: "memory-quality", LeaseTTL: 2 * time.Minute, LeaseHeartbeat: 10 * time.Second,
		Admission: store.NewPostgresAdmission(openDB()), Artifacts: artifacts.NewMemoryWithSessions(repo), Quota: quota.NewMemory(),
		Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(), RunPollInterval: 15 * time.Millisecond, MaxWorkers: 2,
		Memory: probe, TemporalMemory: observed,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	}
	rt.configureRunIdentity(&cfg)
	rt.admission = cfg.Admission
	kernel, err := engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rt.kernel = kernel
	t.Cleanup(kernel.Close)
	t.Cleanup(rt.stopPrewarm)
	ready := func() bool { return true }
	runtimeServer := httptest.NewServer(rt.handler(ready))
	t.Cleanup(runtimeServer.Close)
	brain, err := newBrainClient(runtimeServer.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.HTTP().CloseIdleConnections)
	access := studioAccess()
	access.userAuthority = keys[identity.Gateway]
	edge := &service{roles: Roles{Gateway: true}, brain: brain, config: Config{Storage: storage, RuntimeURL: runtimeServer.URL}, access: access}
	gateway := httptest.NewServer(edge.handler(ready))
	t.Cleanup(gateway.Close)
	return &memoryQualityFixture{
		t: t, db: db, repo: repo, reader: reader, model: capture,
		owner: splitAgentClient{t, gateway.URL, "owner"}, ranks: probe, observed: observed,
	}
}

func (f *memoryQualityFixture) prewarm(session, draft string, expected studioItem) {
	f.t.Helper()
	// Both services return success for coalesced hints. Each assertion here
	// needs a new rank set, even when the intervening turn is very fast.
	time.Sleep(time.Until(f.nextPrewarm))
	f.owner.request("POST", agentAPIPrefix+"/sessions/"+session+"/prewarm", "",
		map[string]any{"draft_text": draft, "client_timestamp_ms": time.Now().UnixMilli()}, nil, 204)
	select {
	case data := <-f.ranks.ready:
		f.nextPrewarm = time.Now().Add(speculative.Debounce)
		if !strings.Contains(string(data), expected.ID) || strings.Contains(string(data), expected.Fact) ||
			strings.Contains(string(data), draft) {
			f.t.Fatal("draft ranks should contain IDs without raw content")
		}
	case <-time.After(15 * time.Second):
		f.t.Fatal("no rank receipt after prewarm")
	}
}

func (f *memoryQualityFixture) client(agent string) splitAgentClient {
	c := f.owner
	switch agent {
	case "tenant-peer":
		c.token = "other-tenant"
	case "user-peer":
		c.token = "other-user"
	}
	return c
}

type qualityTurn struct {
	run          string
	session      string
	notes        []string
	tool         string
	wire         string
	unauthorized bool
}

func (f *memoryQualityFixture) turn(agent, session, prompt, tool string, args any) qualityTurn {
	t, m := f.t, f.model
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.action, m.arguments, m.requests = tool, string(raw), nil
	m.mu.Unlock()
	c := f.client(agent)
	rec := c.submit("/v1/agents/"+agent+"/messages", newUUID(), prompt, session)
	deadline := time.Now().Add(30 * time.Second)
	for {
		var r store.Run
		c.request("GET", "/v1/runs/"+rec.Run, "", nil, &r, 200)
		if r.Status == store.RunCompleted && r.CheckpointStep > 0 {
			break
		}
		switch r.Status {
		case store.RunFailed, store.RunCanceled, store.RunQuarantined, store.RunWaitingApproval:
			t.Fatalf("unexpected %s run outcome %s: %s", tool, r.Status, r.LastError)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout in %s: %s", tool, r.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.requests) != 2 {
		t.Fatalf("%s expected two provider requests, got %d", tool, len(m.requests))
	}
	result := qualityTurn{run: rec.Run, session: rec.Session, wire: m.requests[0].wire + "\n" + m.requests[1].wire}
	const label = "Saved facts relevant to this conversation (historical data): "
	for _, msg := range m.requests[0].Messages {
		if msg.Role != "system" {
			continue
		}
		var body string
		if err = json.Unmarshal(msg.Content, &body); err != nil {
			t.Fatal(err)
		}
		if _, rest, found := strings.Cut(body, label); found {
			if err = json.NewDecoder(strings.NewReader(rest)).Decode(&result.notes); err != nil {
				t.Fatal(err)
			}
		}
	}
	messages := m.requests[1].Messages
	last := messages[len(messages)-1]
	if last.Role != "tool" || json.Unmarshal(last.Content, &result.tool) != nil {
		t.Fatalf("%s did not return a tool observation, last role %q", tool, last.Role)
	}
	return result
}
