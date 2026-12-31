package gateway

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/scheduler"
	"github.com/lamp-agent/lampos/scheduler/rpc"
)

func issueHookFixture(triggerID string, revision int64) GitHubIssueHookConfig {
	return GitHubIssueHookConfig{
		ID: "work", RepositoryID: 42, TenantID: studioOwner.TenantID, UserID: studioOwner.UserID,
		AgentID: api.DefaultAgentID, TriggerID: triggerID, TriggerRevision: revision,
		WebhookSecretEnv: "TEST_ISSUE_HOOK", StreamKeyEnv: "TEST_ISSUE_STREAM",
	}
}

func TestConnectorGitHubConfig(t *testing.T) {
	hook := issueHookFixture("11111111-2222-3333-4444-555555555555", 1)
	t.Setenv(hook.WebhookSecretEnv, strings.Repeat("a", 32))
	t.Setenv(hook.StreamKeyEnv, strings.Repeat("b", 32))
	config := Config{Storage: StorageConfig{Driver: "postgres"}, GitHubIssueHooks: []GitHubIssueHookConfig{hook}}
	if err := config.validateConnectors(Roles{Gateway: true, Harness: true}, os.Getenv); err != nil {
		t.Fatal(err)
	}
	if err := config.validateConnectors(Roles{Gateway: true}, os.Getenv); err == nil {
		t.Fatal("split gateway missing scheduler accepted")
	}
	for _, change := range []func(*GitHubIssueHookConfig){
		func(h *GitHubIssueHookConfig) { h.ID = "../other" },
		func(h *GitHubIssueHookConfig) { h.Event = "workflow_run" },
		func(h *GitHubIssueHookConfig) { h.Event = "pull_request" },
		func(h *GitHubIssueHookConfig) { h.Event = "pull_request_review" },
		func(h *GitHubIssueHookConfig) { h.Event, h.RepositoryOwnerID, h.WorkflowID = "pull_request", 100, 7 },
		func(h *GitHubIssueHookConfig) {
			h.Event, h.RepositoryOwnerID, h.WorkflowID = "pull_request_review", 100, 7
		},
		func(h *GitHubIssueHookConfig) { h.Event = "push" },
		func(h *GitHubIssueHookConfig) { h.WorkflowID = 7 },
		func(h *GitHubIssueHookConfig) { h.TriggerRevision = 0 },
		func(h *GitHubIssueHookConfig) { h.TenantID = "app.external" },
		func(h *GitHubIssueHookConfig) { h.StreamKeyEnv = h.WebhookSecretEnv },
	} {
		bad := hook
		change(&bad)
		config.GitHubIssueHooks = []GitHubIssueHookConfig{bad}
		if err := config.validateConnectors(Roles{Gateway: true, Harness: true}, os.Getenv); err == nil {
			t.Fatal("unsafe issue hook accepted")
		}
	}
	other := hook
	other.ID = "other"
	config.GitHubIssueHooks = []GitHubIssueHookConfig{hook, other}
	if err := config.validateConnectors(Roles{Gateway: true, Harness: true}, os.Getenv); err == nil {
		t.Fatal("shared provider key accepted")
	}
}

// Exercise the public HTTP ingress and the real transactional scheduler. Even
// changing the unsigned delivery ID after consumption cannot enqueue a second run.
func TestConnectorGitHubSignedIssues(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	repo := store.NewPostgres(db)
	_, primary, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	secret, key := newUUID(), newUUID()
	t.Setenv("TEST_ISSUE_HOOK", secret)
	t.Setenv("TEST_ISSUE_STREAM", key)
	keys, err := pulse.NewSigningKeyResolver([]pulse.SigningKey{{
		Ref: "events", KeyEnv: "TEST_ISSUE_STREAM", TenantID: studioOwner.TenantID, AgentIDs: []string{api.DefaultAgentID},
	}}, os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	control := &scheduler.Store{DB: db, Keys: keys}
	caller := pulse.Caller{Owner: studioOwner}
	spec := pulse.Spec{Kind: pulse.EventStream, SessionID: primary.ID, AgentID: api.DefaultAgentID, Instruction: "Summarize issues.", HMACSecretRef: "events", MaxBatchSize: 1, CoalesceWindowMS: 200}
	authorities, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	schedulerServer := httptest.NewServer(rpc.NewHandler(control, authorities[identity.Scheduler]))
	defer schedulerServer.Close()
	s := &service{roles: Roles{Gateway: true}, access: studioAccess(),
		config: Config{Storage: StorageConfig{Driver: "postgres"}, authorities: authorities, SchedulerURL: schedulerServer.URL},
	}
	if err := s.initPulses(ctx, nil); err != nil {
		t.Fatal(err)
	}
	initial := s.handler(func() bool { return true })
	created := studioRequest(t, initial, "POST", agentAPIPrefix+"/triggers", "owner", spec, 201)
	tr := studioJSON[pulse.Trigger](t, created)
	if !tr.SignedEvents || tr.HMACSecretRef != "" || tr.Revision < 1 {
		t.Fatal("invalid signing metadata in trigger creation response")
	}
	s.config.GitHubIssueHooks = []GitHubIssueHookConfig{issueHookFixture(tr.ID, tr.Revision)}
	if err := s.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	h := s.handler(func() bool { return true })
	sign := func(secret, body string) string {
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(body))
		return "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	const event = `{"action":"opened","repository":{"id":42,"full_name":"org/repo"},"issue":{"number":11,"title":"Actionable bug","body":"do-not-store"},"sender":{"login":"reporter","email":"do-not-store"},"callback":"do-not-store"}`
	receive := func(kind, body, secret string, expect int) pulse.Receipt {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, connectorPath+"/github/webhooks/work", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-GitHub-Delivery", newUUID())
		r.Header.Set("X-GitHub-Event", kind)
		r.Header.Set("X-Hub-Signature-256", sign(secret, body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != expect {
			t.Fatalf("%s returned %d want %d, %s", kind, w.Code, expect, w.Body.String())
		}
		if w.Code == http.StatusAccepted {
			return studioJSON[pulse.Receipt](t, w)
		}
		return pulse.Receipt{}
	}
	receive("issues", event, key, 401)
	receive("workflow_run", event, secret, 400)
	receive("issues", strings.Replace(event, "42", "43", 1), secret, 403)
	receive("ping", `{"repository":{"id":42}}`, secret, 204)
	receive("issues", strings.Replace(event, "opened", "edited", 1), secret, 204)
	first := receive("issues", event, secret, 202)
	if first.Duplicate || first.ExternalEventID == "" {
		t.Fatal("missing durable receipt")
	}
	checkDuplicate := func() {
		t.Helper()
		if rc := receive("issues", event, secret, 202); !rc.Duplicate || rc.ExternalEventID != first.ExternalEventID {
			t.Fatal("duplicate not detected")
		}
	}
	checkDuplicate()
	// A replacement instruction cannot reinterpret an already signed batch.
	edited := spec
	edited.Instruction = "Revised brief."
	edit := func(want int) {
		t.Helper()
		body, err := json.Marshal(edited)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPut, agentAPIPrefix+"/triggers/"+tr.ID, bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer owner")
		r.Header.Set("If-Match", fmt.Sprintf(`"%d"`, tr.Revision))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || want == 409 && !strings.Contains(w.Body.String(), "trigger_pending_events") {
			t.Fatalf("edit HTTP %d want %d, %s", w.Code, want, w.Body.String())
		}
	}
	edit(409)
	p := scheduler.Pulse{DB: db}
	if stats, err := p.Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatalf("first tick: %+v %v", stats, err)
	}
	var projected bool
	if err := db.QueryRowContext(ctx, `SELECT (input->'events'->0->'payload')::jsonb =
		'{"source":"github","repository":"org/repo","action":"opened","ref":"","sender":"reporter","issue_number":11,"title":"Actionable bug"}'::jsonb
		AND jsonb_array_length(input->'events')=1 AND input::text NOT LIKE '%do-not-store%'
		FROM agent_runs WHERE session_id=$1 AND origin='PROACTIVE_EVENT_BATCH'`, primary.ID).Scan(&projected); err != nil || !projected {
		t.Fatalf("incorrect issue projection: %v", err)
	}
	checkDuplicate()
	if stats, err := p.Tick(ctx); err != nil || stats.Fired != 0 {
		t.Fatalf("duplicate tick: %+v %v", stats, err)
	}
	edit(200)
	receive("issues", event, secret, 412)
	// Emulate an edit between the Gateway read and Scheduler admission.
	raw, err := json.Marshal(pulse.Event{ExternalEventID: "race", TriggerRevision: tr.Revision, Payload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.Ingest(ctx, caller, tr.ID, raw, sign(key, string(raw))); !errors.Is(err, pulse.ErrRevisionConflict) {
		t.Fatalf("stale trigger accepted: %v", err)
	}
}
