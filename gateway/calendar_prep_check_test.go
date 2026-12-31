package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/scheduler"
	"github.com/lamp-agent/lampos/scheduler/rpc"
)

// Public Gateway and both signed internal hops, with a shared installed
// Agent. The creator owns the policy, the subscriber owns both grants.
func TestCalendarPrepSignedAdmission(t *testing.T) {
	ctx := t.Context()
	db := interopPolicyDB(t)
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	repo := store.NewPostgres(db)
	if _, _, err := repo.EnsureDot(ctx, studioOwner); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	t.Setenv("TEST_GOOGLE_SECRET", "fixture-google-secret")
	cfg := Config{Storage: StorageConfig{Driver: "postgres"}, Connectors: []ConnectorOAuthConfig{{
		Provider: "google", ClientID: "fixture", ClientSecretEnv: "TEST_GOOGLE_SECRET", RedirectURL: "https://fixture.example/v1/connectors/google/callback",
		Scopes: []string{pulse.CalendarRead, pulse.CalendarOwned, pulse.CalendarEditable},
	}}}
	back := &service{roles: Roles{Harness: true}, config: cfg, db: db, repo: repo, runs: repo, workbenchHistory: repo,
		agents: repo.AgentRegistry(), runtimeAuthority: keys[identity.Runtime]}
	if err := back.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	grant := func(label string, scopes ...string) string {
		t.Helper()
		m, err := seedConnector(t, back.connectorVault, "google", label, "", scopes, newUUID())
		if err != nil {
			t.Fatal(err)
		}
		return m.ID
	}
	read := grant("Watch", pulse.CalendarRead)
	owned := grant("Prepare", pulse.CalendarRead, pulse.CalendarOwned)
	editable := grant("Alternate", pulse.CalendarEditable, pulse.CalendarRead)
	back.connectorVault.Client.Transport = snapshotTransport(func(*http.Request) (*http.Response, error) {
		t.Error("enrollment contacted the provider")
		return nil, errors.New("unexpected calendar call")
	})
	var outage, switchPin atomic.Bool
	mux := http.NewServeMux()
	back.mountBrain(mux)
	runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if outage.Load() && strings.HasSuffix(r.URL.Path, "/Agents") {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer runtime.Close()
	brain, err := newBrainClient(runtime.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()
	var target sessionInfo
	schedulerControl := &scheduler.Store{DB: db}
	control := rpc.NewHandler(schedulerControl, keys[identity.Scheduler])
	sched := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if switchPin.Swap(false) {
			// Between successful resolution and admission, assign a version
			// whose read scope is narrower than the current publication.
			if _, err := db.ExecContext(ctx, "UPDATE sessions SET evolution_version=2 WHERE id=$1", target.ID); err != nil {
				t.Error(err)
			}
		}
		control.ServeHTTP(w, r)
	}))
	defer sched.Close()
	cfg.SchedulerURL, cfg.RuntimeURL = sched.URL, runtime.URL
	cfg.authorities = map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}
	edge := &service{roles: Roles{Gateway: true}, config: cfg, brain: brain, access: studioAccess()}
	if err := edge.initPulses(ctx, nil); err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(edge.handler(func() bool { return true }))
	defer h.Close()
	owner := splitAgentClient{t, h.URL + agentAPIPrefix, "owner"}
	creator := splitAgentClient{t, h.URL + agentAPIPrefix, "other-user"}
	foreign := splitAgentClient{t, h.URL + agentAPIPrefix, "other-tenant"}
	const agent = "calendar-public"
	const path = "/agents/" + agent
	v := registry.Version{SystemPrompt: "Help with scheduling."}
	creator.request("POST", "/agents", "", createAgent{ID: agent, Visibility: registry.Public, Archetype: registry.Companion, Version: v}, nil, 201)
	owner.request("POST", "/me"+path+"/install", "", map[string]any{}, nil, 200)
	owner.request("POST", path+"/sessions", "", map[string]string{}, &target, 201)
	spec := pulse.Spec{AgentID: agent, SessionID: target.ID, OperationID: "calendar-check", Kind: pulse.Cron, Cron: "0 8 * * *", Instruction: "Remind me.",
		Snapshot: &pulse.Snapshot{Kind: pulse.SnapshotCalendarPrep, ConnectionID: read, PrepConnectionID: owned}}
	post := func(want int) pulse.Trigger {
		t.Helper()
		var tr pulse.Trigger
		var out any
		if want == 201 {
			out = &tr
		}
		owner.request("POST", "/triggers", "", spec, out, want)
		return tr
	}
	// Enrollment metadata belongs to the authenticated internal call.
	owner.request("POST", "/triggers", "", struct {
		pulse.Spec
		Check pulse.CalendarPrepCheck `json:"calendar_check"`
	}{spec, pulse.CalendarPrepCheck{PublishedVersion: 1, SessionVersion: 1, Owned: true}}, nil, 400)
	post(403) // no tools
	v.ToolPolicy = registry.ToolPolicy{AllowedTools: []string{"gcal_list_events", "gcal_create_event"},
		ConnectorScopes: map[string][]string{"google": {pulse.CalendarRead}}}
	publish := func() { t.Helper(); creator.request("POST", path+"/versions", "", v, nil, 201) }
	publish()
	post(403) // cannot write
	v.ToolPolicy.ConnectorScopes["google"] = []string{pulse.CalendarRead, pulse.CalendarOwned}
	publish()
	var snapshot registry.Snapshot
	owner.request("GET", path, "", nil, &snapshot, 200)
	if snapshot.Binding.AgentID != agent || snapshot.Definition.LatestVersion != 3 || len(snapshot.Version.ToolPolicy.ConnectorScopes["google"]) != 2 {
		t.Fatal("installed subscriber cannot check current grants")
	}
	spec.Snapshot.PrepConnectionID = editable
	post(403) // exact write scope matters
	spec.Snapshot.PrepConnectionID = owned
	creator.request("POST", "/triggers", "", spec, nil, 404)
	foreign.request("POST", "/triggers", "", spec, nil, 404)
	var other sessionInfo
	creator.request("POST", path+"/sessions", "", map[string]string{}, &other, 201)
	wrongOwner := spec
	wrongOwner.SessionID = other.ID
	creator.request("POST", "/triggers", "", wrongOwner, nil, 403)
	switchPin.Store(true)
	post(409) // stale preflight, selected version changed
	post(403) // pinned version 2 permits reads only
	if _, err := db.ExecContext(ctx, "UPDATE sessions SET evolution_version=NULL WHERE id=$1", target.ID); err != nil {
		t.Fatal(err)
	}
	legacy := pulse.Caller{Owner: studioOwner}
	if _, err := schedulerControl.Create(ctx, legacy, spec); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("fresh enrollment without preflight: %v", err)
	}
	created := post(201)
	if created.ID == "" || created.Revision != 1 {
		t.Fatal("missing trigger receipt")
	}
	if receipt, err := schedulerControl.Create(ctx, legacy, spec); err != nil || receipt.ID != created.ID {
		t.Fatalf("a prior enrollment could not be read during upgrade: %v", err)
	}
	put := func(rev int, want int) {
		t.Helper()
		body, _ := json.Marshal(spec)
		r := httptest.NewRequest("PUT", agentAPIPrefix+"/triggers/"+created.ID, strings.NewReader(string(body)))
		r.Header.Set("Authorization", "Bearer owner")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("If-Match", fmt.Sprintf(`"%d"`, rev))
		w := httptest.NewRecorder()
		h.Config.Handler.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("PUT %d returned %d want %d", rev, w.Code, want)
		}
	}
	// A compatible session pin is valid even when it differs from the
	// latest version. Future policy revocation still narrows this pin.
	v.SystemPrompt = "Help with meetings."
	publish()
	if _, err := db.ExecContext(ctx, "UPDATE sessions SET evolution_version=3 WHERE id=$1", target.ID); err != nil {
		t.Fatal(err)
	}
	put(1, 200)
	replay := func() {
		t.Helper()
		if again := post(201); again.ID != created.ID || again.Revision != 2 {
			t.Fatal("replay changed the trigger")
		}
	}
	outage.Store(true)
	replay()
	put(1, 412)
	put(2, 503)
	outage.Store(false)
	v.ToolPolicy.AllowedTools = []string{"gcal_list_events"}
	publish()
	replay()
	put(1, 412)
	put(2, 403)
	spec.Instruction = "Something else"
	post(409)
	spec.Instruction = "Remind me."
	spec.OperationID = "another"
	post(403)
	spec.OperationID = "calendar-check"
	if _, err := back.connectorVault.Apply(ctx, connectors.Request{Action: "revoke", Owner: studioOwner, ID: owned}); err != nil {
		t.Fatal(err)
	}
	post(403) // revoked credentials still fail the original account check
	// Suspension becomes visible on the first due check. The revoked
	// account must prevent a run both before and after a replay.
	if _, err := db.ExecContext(ctx, "UPDATE triggers SET next_fire_at=clock_timestamp()-interval '1 second' WHERE id=$1", created.ID); err != nil {
		t.Fatal(err)
	}
	if stats, err := (scheduler.Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 0 {
		t.Fatalf("fired without an account: %+v %v", stats, err)
	}
	post(403)
	var paused pulse.Trigger
	owner.request("GET", "/triggers/"+created.ID, "", nil, &paused, 200)
	if paused.PauseReason != pulse.PauseConnectionUnavailable || paused.NextFireAt != nil || paused.Revision != 3 {
		t.Fatal("replay resumed a revoked subscription")
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM triggers").Scan(&count); err != nil || count != 1 {
		t.Fatalf("created %d subscriptions: %v", count, err)
	}
}
