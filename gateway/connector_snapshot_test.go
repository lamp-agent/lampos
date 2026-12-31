package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
)

type snapshotTransport func(*http.Request) (*http.Response, error)

func (f snapshotTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type snapshotModel struct {
	providers.Loopback
	requests     chan providers.ChatRequest
	propose      *atomic.Bool
	beforeAnswer func(context.Context) error
}

func (m snapshotModel) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	select {
	case m.requests <- req:
	case <-ctx.Done():
		return ctx.Err()
	}
	if m.beforeAnswer != nil {
		if err := m.beforeAnswer(ctx); err != nil {
			return err
		}
	}
	if m.propose.Swap(false) {
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{
			ID: "repeat", Name: "gmail_list_messages", Arguments: `{"query":"anything"}`,
		}}, FinishReason: "tool_calls"})
	}
	return emit(providers.ChatDelta{Text: "Review the private briefing.", FinishReason: "stop"})
}

func TestMemoryTriggerRejectsOAuthSnapshot(t *testing.T) {
	snap := pulse.Snapshot{Kind: pulse.SnapshotGmail}
	if _, err := normalizeMemoryTrigger(&pulse.Spec{Kind: pulse.Cron, Cron: "0 8 * * *", SessionID: newUUID(), AgentID: api.DefaultAgentID, Instruction: "Brief", Snapshot: &snap}, time.Now()); err == nil {
		t.Fatal("in-memory control accepted OAuth snapshot")
	}
}

// Real SQL, published Agent policy, an authenticated owner, the Scheduler
// and durable worker. The Google transport is entirely in process.
func TestConnectorPulseSnapshot(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	repo := store.NewPostgres(db)
	if _, _, err := repo.EnsureDot(ctx, studioOwner); err != nil {
		t.Fatal(err)
	}
	scopes := []string{googleScope + "gmail.readonly", googleScope + "calendar.events.readonly"}
	s := &service{roles: Roles{Harness: true}, db: db, repo: repo, runs: repo, workbenchHistory: repo, pulse: &scheduler.Store{DB: db},
		agents: registry.NewPostgres(db), runtimeAuthority: keys[identity.Runtime],
		config: Config{Storage: StorageConfig{Driver: "postgres"}, Connectors: []ConnectorOAuthConfig{{
			Provider: "google", ClientID: "fixture", ClientSecretEnv: "TEST_GOOGLE_SECRET",
			RedirectURL: "https://fixture.example/v1/connectors/google/callback",
			Scopes:      append(scopes, googleScope+"gmail.send"),
		}}},
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	t.Setenv("TEST_GOOGLE_SECRET", "fixture-google-secret")
	if !s.config.supportsPulseSnapshots() {
		t.Fatal("missing deployment capability")
	}
	subjectToApproval := s.config
	subjectToApproval.ApprovalTools = []string{"gmail_list_messages"}
	if subjectToApproval.supportsPulseSnapshotKind(pulse.SnapshotGmail) || !subjectToApproval.supportsPulseSnapshotKind(pulse.SnapshotCalendar) {
		t.Fatal("scheduled tool bypassed attended-only policy")
	}
	for _, field := range []*string{&s.config.Connectors[0].TokenURL, &s.config.Connectors[0].AuthorizeURL, &s.config.Connectors[0].BaseURL} {
		*field = "https://example.invalid/relay"
		if s.config.supportsPulseSnapshots() {
			t.Fatal("custom OAuth destination accepted for scheduled reads")
		}
		*field = ""
	}
	if err := s.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	v := s.connectorVault
	account, err := seedConnector(t, v, "google", "Brief", "", scopes, "briefing-bearer")
	if err != nil {
		t.Fatal(err)
	}
	mixed, err := seedConnector(t, v, "google", "", "", s.config.Connectors[0].Scopes, "wrong-bearer")
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	var revoke, edit, editDuringInference atomic.Bool
	var activeTrigger atomic.Pointer[pulse.Trigger]
	v.Client.Transport = snapshotTransport(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.Method != "GET" || r.Body != nil || r.URL.Scheme != "https" || r.Header.Get("Authorization") != "Bearer briefing-bearer" {
			return nil, fmt.Errorf("unexpected request method or account")
		}
		var body string
		q := r.URL.Query()
		switch r.URL.Host + r.URL.Path {
		case "gmail.googleapis.com/gmail/v1/users/me/labels/INBOX":
			if len(q) != 1 || q.Get("fields") != "messagesUnread,threadsUnread" {
				t.Error("unsafe Gmail query")
			}
			body = `{"messagesUnread":17,"threadsUnread":8,"name":"drop-me","id":"drop-me"}`
		case "www.googleapis.com/calendar/v3/calendars/primary/events":
			from, e1 := time.Parse(time.RFC3339, q.Get("timeMin"))
			to, e2 := time.Parse(time.RFC3339, q.Get("timeMax"))
			if len(q) != 6 || e1 != nil || e2 != nil || to.Sub(from) != 24*time.Hour || q.Get("maxResults") != "10" ||
				q.Get("orderBy") != "startTime" || q.Get("singleEvents") != "true" || q.Get("fields") != "items(summary,start(date,dateTime),end(date,dateTime)),nextPageToken" {
				t.Error("unsafe Calendar query")
			}
			body = fmt.Sprintf(`{"items":[{"summary":"Morning review","description":"drop-me","attendees":[{"email":"drop-me"}],"start":{"dateTime":%q},"end":{"dateTime":%q}}],"nextPageToken":"drop-me"}`, from.Add(time.Hour).Format(time.RFC3339), from.Add(2*time.Hour).Format(time.RFC3339))
		default:
			return nil, fmt.Errorf("unexpected endpoint")
		}
		if edit.Swap(false) {
			tr := activeTrigger.Load()
			spec := tr.Spec
			spec.Instruction = "Changed briefing."
			if _, err := s.pulse.Update(r.Context(), pulse.Caller{Owner: studioOwner}, tr.ID, tr.Revision, spec); err != nil {
				t.Error(err)
			}
		}
		if revoke.Swap(false) {
			if _, err := v.Apply(r.Context(), connectors.Request{Action: "revoke", Owner: studioOwner, ID: account.ID}); err != nil {
				t.Error(err)
			}
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})
	model := snapshotModel{requests: make(chan providers.ChatRequest, 8), propose: new(atomic.Bool), beforeAnswer: func(ctx context.Context) error {
		if !editDuringInference.Swap(false) {
			return nil
		}
		tr := activeTrigger.Load()
		spec := tr.Spec
		spec.Instruction = "Edited while generating a briefing."
		_, err := s.pulse.Update(ctx, pulse.Caller{Owner: studioOwner}, tr.ID, tr.Revision, spec)
		if err != nil {
			t.Error(err)
		}
		return err
	}}
	cfg := engine.Config{Store: repo, Durable: repo, Agents: s.agents, Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(),
		Tools: operationalTools{connectors: connectors.NewTools(v)}, RunPollInterval: 15 * time.Millisecond,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	}
	tools := []string{"gmail_list_messages", "gcal_list_events"}
	cfg.Primary.ToolNames = append(cfg.Primary.ToolNames, tools...)
	cfg.Worker.ToolNames = append(cfg.Worker.ToolNames, tools...)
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
	const agent = "brief-reader"
	client.request("POST", "/agents", "", createAgent{ID: agent, Visibility: registry.Private, Archetype: registry.Companion, Version: registry.Version{
		SystemPrompt: "Give a concise briefing.", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: tools, ConnectorScopes: map[string][]string{"google": scopes}},
	}}, nil, 201)
	wait := func(id string, want store.RunStatus) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			var r store.Run
			client.request("GET", "/runs/"+id, "", nil, &r, 200)
			if r.Status == want {
				return
			}
			if time.Now().After(deadline) || r.Status != store.RunQueued && r.Status != store.RunRunning {
				t.Fatalf("want %s got %s (%s)", want, r.Status, r.LastError)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	var seed agentRunReceipt
	client.request("POST", "/agents/"+agent+"/messages", "seed", map[string]string{"text": "private-history"}, &seed, 202)
	wait(seed.Run, store.RunCompleted)
	if len(model.requests) != 1 {
		t.Fatal("unexpected interactive model call count")
	}
	<-model.requests
	spec := pulse.Spec{AgentID: agent, SessionID: seed.Session, Kind: pulse.Cron, Cron: "0 8 * * *", Instruction: "Give me my briefing.",
		Snapshot: &pulse.Snapshot{Kind: pulse.SnapshotGmail, ConnectionID: mixed.ID}}
	client.request("POST", "/triggers", "", spec, nil, 403)
	spec.Snapshot.ConnectionID = account.ID
	fire := func(kind string) string {
		t.Helper()
		spec.Snapshot.Kind = kind
		var tr pulse.Trigger
		client.request("POST", "/triggers", "", spec, &tr, 201)
		if tr.Snapshot == nil || *tr.Snapshot != *spec.Snapshot {
			t.Fatal("missing pinned snapshot")
		}
		activeTrigger.Store(&tr)
		if _, err := db.ExecContext(ctx, "UPDATE triggers SET next_fire_at=clock_timestamp()-interval '1 second' WHERE id=$1", tr.ID); err != nil {
			t.Fatal(err)
		}
		p := scheduler.Pulse{DB: db}
		if stats, err := p.Tick(ctx); err != nil || stats.Fired != 1 {
			t.Fatalf("tick %+v %v", stats, err)
		}
		var id string
		if err := db.QueryRowContext(ctx, "SELECT run_id FROM trigger_firings WHERE trigger_id=$1", tr.ID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		s.kernel.Scheduler().Wake()
		return id
	}
	for _, tc := range []struct{ kind, field string }{{pulse.SnapshotGmail, "unread_messages"}, {pulse.SnapshotCalendar, "Morning review"}} {
		id := fire(tc.kind)
		wait(id, store.RunCompleted)
		if len(model.requests) != 1 {
			t.Fatal("expected exactly one scheduled model call")
		}
		request := <-model.requests
		if len(request.Tools) != 2 || request.Tools[0].Name != "suppress_proactive_output" || request.Tools[1].Name != "propose_owner_action" {
			t.Fatal("ambient tools exposed to scheduled model")
		}
		data, _ := json.Marshal(request.Messages)
		for _, blocked := range []string{"drop-me", "private-history", account.ID, "briefing-bearer", "fixture-google-secret", "wrong-bearer"} {
			if strings.Contains(string(data), blocked) {
				t.Fatal("unapproved field in Pulse context")
			}
		}
		if !strings.Contains(string(data), tc.field) || !strings.Contains(string(data), tc.kind) {
			t.Fatal("missing fixed briefing fields")
		}
		var saved, taint string
		if err := db.QueryRowContext(ctx, "SELECT input::text || COALESCE(checkpoint::text,''), taint_state::text FROM agent_runs WHERE id=$1", id).Scan(&saved, &taint); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(saved, tc.field) || strings.Contains(saved, account.ID) || !strings.Contains(taint, "external_events") {
			t.Fatalf("snapshot persistence or provenance mismatch, taint=%s", taint)
		}
		var page struct{ Items []api.ProactiveInboxItem }
		client.request("GET", "/inbox?status=INFO_ONLY&limit=1", "", nil, &page, 200)
		if len(page.Items) != 1 || page.Items[0].SourceRunID != id || page.Items[0].Summary != "Review the private briefing." ||
			len(page.Items[0].SourceEvents) != 0 || page.Items[0].ActionHash != "" {
			t.Fatal("expected only the published report in the owner's inbox")
		}
	}
	if calls.Load() != 2 {
		t.Fatal("unexpected repeated read")
	}
	// A fabricated call to a normally enabled tool cannot initiate another
	// read, even when the chosen grant would allow it on an interactive turn.
	model.propose.Store(true)
	wait(fire(pulse.SnapshotGmail), store.RunFailed)
	if len(model.requests) != 1 || calls.Load() != 3 {
		t.Fatal("model could dispatch an extra read")
	}
	<-model.requests
	edit.Store(true)
	wait(fire(pulse.SnapshotCalendar), store.RunFailed)
	if len(model.requests) != 0 || calls.Load() != 4 {
		t.Fatal("stale snapshot released after trigger edit")
	}
	// An account and instruction were valid when evidence reached inference,
	// but the owner edited the subscription before the report was published.
	editDuringInference.Store(true)
	stale := fire(pulse.SnapshotCalendar)
	wait(stale, store.RunFailed)
	if len(model.requests) != 1 || calls.Load() != 5 {
		t.Fatal("did not exercise the publication fence")
	}
	<-model.requests
	var reports struct{ Items []api.ProactiveInboxItem }
	client.request("GET", "/inbox?status=INFO_ONLY", "", nil, &reports, 200)
	if len(reports.Items) != 2 {
		t.Fatal("published a stale briefing")
	}
	// Revocation after the provider request fences the data before release.
	revoke.Store(true)
	wait(fire(pulse.SnapshotGmail), store.RunFailed)
	if len(model.requests) != 0 || calls.Load() != 6 {
		t.Fatal("revoked snapshot reached model or was retried")
	}
}
