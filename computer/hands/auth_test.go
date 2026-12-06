package hands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// The fixtures reuse signed grants across several requests. Let elapsed time
// advance normally even if the VM adjusts its wall clock between requests.
func testAuthorities(t *testing.T) map[string]*identity.Authority {
	t.Helper()
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

func TestOnlineLeaseCheckUsesComputerdWorkload(t *testing.T) {
	keys := testAuthorities(t)
	var status atomic.Int32
	status.Store(http.StatusOK)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if _, err := keys[identity.Runtime].VerifyWorkload(token, identity.Computerd); !ok || err != nil {
			t.Error("invalid computerd workload")
		}
		var q struct {
			Owner     api.Scope `json:"owner"`
			RunID     string    `json:"run_id"`
			SessionID string    `json:"session_id"`
			Epoch     uint64    `json:"lease_epoch"`
		}
		if r.Method != "POST" || r.URL.Path != "/internal/lamp/runtime/v1/CheckLease" || json.NewDecoder(r.Body).Decode(&q) != nil ||
			q.Owner != alice || q.RunID != "run" || q.SessionID != "session" || q.Epoch != 2 {
			t.Error("incorrect lease probe")
		}
		w.WriteHeader(int(status.Load()))
		if status.Load() == http.StatusOK {
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer srv.Close()
	check, err := NewLeaseChecker(srv.URL, keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	if err := check(context.Background(), alice, identity.Actor{RunID: "run", SessionID: "session", LeaseEpoch: 2, AgentID: api.DefaultAgentID, AgentVersion: 1}); err != nil {
		t.Fatal(err)
	}
	for _, denied := range []int{http.StatusForbidden, http.StatusServiceUnavailable} {
		status.Store(int32(denied))
		if err := check(context.Background(), alice, identity.Actor{RunID: "run", SessionID: "session", LeaseEpoch: 2, AgentID: api.DefaultAgentID, AgentVersion: 1}); err == nil {
			t.Fatalf("accepted check returning %d", denied)
		}
	}
}

func TestManualStreamTracksCurrentAgentAndIssuingSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	keys := testAuthorities(t)
	const agent = "desktop-agent"
	const session = "manual-session"
	const scope = "computer:personal:desktop"
	var current atomic.Int32
	current.Store(4)
	version := 4
	check := func(ctx context.Context, o api.Scope, a identity.Actor) error {
		grant := identity.ManualControlScope(ctx)
		if o != alice || a.AgentID != agent || a.AgentVersion != int(current.Load()) || a.RunID != "" || a.LeaseEpoch != 0 || (grant != scope && grant != wire.ReleaseDesktopScope) {
			return api.ErrForbidden
		}
		return nil
	}
	s := fixture(t, NewMock(), Config{})
	h, err := s.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	grant := scope
	sign := func(_ context.Context, owner api.Scope, sid string, h http.Header) error {
		passport, err := keys[identity.Gateway].MintUserControl(owner, sid, agent, version, []string{grant})
		if err != nil {
			return err
		}
		workload, err := keys[identity.Gateway].MintWorkload(identity.Computerd)
		if err != nil {
			return err
		}
		h.Set("Authorization", "Bearer "+workload)
		h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(sid)))
		h.Set(identity.PassportHeader, passport)
		return nil
	}
	client, err := wire.NewSignedClient(server.URL, sign, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	q := wire.DesktopRequest{AgentID: agent, AgentVersion: 4, SessionID: session, Action: "view"}
	view, err := client.Desktop(ctx, alice, q)
	if err != nil {
		t.Fatal(err)
	}
	release := q
	release.Action, release.SessionID, release.LeaseID = "release", "other-session", view.LeaseID
	grant = wire.ReleaseDesktopScope
	if _, err := client.Desktop(ctx, alice, release); err == nil {
		t.Fatal("foreign session released view")
	}
	grant = scope
	dial := func(sid string) (*websocket.Conn, error) {
		endpoint, headers, err := client.StreamEndpointForSessionContext(ctx, alice, sid, view.LeaseID)
		if err != nil {
			return nil, err
		}
		conn, _, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: server.Client(), HTTPHeader: headers, Subprotocols: []string{"binary"}})
		return conn, err
	}
	if wc, err := dial("other-session"); err == nil {
		wc.CloseNow()
		t.Fatal("foreign session opened view")
	}
	wc, err := dial(session)
	if err != nil {
		t.Fatal(err)
	}
	defer wc.CloseNow()
	if _, data, err := wc.Read(ctx); err != nil || string(data) != "RFB 003.008\n" {
		t.Fatal("no authenticated desktop stream", err)
	}
	unused, err := client.Desktop(ctx, alice, q)
	if err != nil {
		t.Fatal(err)
	}
	current.Store(5)
	if _, _, err = wc.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("active stream did not close after grant was revoked", err)
	}
	if _, err = client.Desktop(ctx, alice, q); err == nil {
		t.Fatal("stale control passport reopened a desktop")
	}
	version = 5
	view.LeaseID = unused.LeaseID
	release.LeaseID = unused.LeaseID
	if replacement, err := dial(session); err == nil {
		replacement.CloseNow()
		t.Fatal("new revision attached a previous revision's lease")
	}
	release.SessionID, release.AgentVersion = session, version
	grant = wire.ReleaseDesktopScope
	if _, err := client.Desktop(ctx, alice, release); err != nil {
		t.Fatal("current session could not release its old lease", err)
	}
}

func TestHandsRequiresWorkloadAndDelegation(t *testing.T) {
	keys := testAuthorities(t)
	const session = "primary-alice"
	const run = "run-alice"
	// Jobs can poll this lease concurrently with a takeover.
	var leaseEpoch atomic.Uint64
	leaseEpoch.Store(8)
	var validLease atomic.Bool
	validLease.Store(true)
	check := func(ctx context.Context, owner api.Scope, act identity.Actor) error {
		if scope := identity.ManualControlScope(ctx); scope != "" {
			if owner == alice && act.SessionID == session && (act.AgentID == api.DefaultAgentID && act.AgentVersion == 1 || act.AgentID == "operator" && act.AgentVersion == 3) && act.LeaseEpoch == 0 && act.RunID == "" && !identity.IsLeaseRelease(ctx) {
				return nil
			}
			return api.ErrForbidden
		}
		runID, sessionID, value := act.RunID, act.SessionID, act.LeaseEpoch
		epoch := leaseEpoch.Load()
		if !validLease.Load() || owner != alice || runID != run || sessionID != session || value > epoch || value != epoch && !identity.IsLeaseRelease(ctx) {
			return api.ErrForbidden
		}
		return nil
	}
	driver := &observed{Mock: NewMock()}
	s := fixture(t, driver, Config{})
	handler, err := s.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	workload := func(role, audience string) string {
		t.Helper()
		raw, err := keys[role].MintWorkload(audience)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	userControl := func(sessionID, scope string) string {
		t.Helper()
		raw, err := keys[identity.Gateway].MintUserControl(alice, sessionID, api.DefaultAgentID, 1, []string{scope})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	delegateAs := func(agent string, version int, scopes ...string) string {
		t.Helper()
		grant, err := identity.AgentRootGrant(alice, "dot", session, agent, version, scopes, 1)
		if err != nil {
			t.Fatal(err)
		}
		passport, _, err := keys[identity.Runtime].MintAgentPassport(context.Background(), grant, identity.DelegationSpec{
			AgentID: agent, AgentVersion: version, DotID: "dot", SessionID: session, RunID: run, LeaseEpoch: leaseEpoch.Load(), Scopes: scopes,
		}, func(ctx context.Context, owner api.Scope, act identity.Actor) error {
			return check(ctx, owner, act)
		})
		if err != nil {
			t.Fatal(err)
		}
		return passport
	}
	delegate := func(scopes ...string) string { return delegateAs(api.DefaultAgentID, 1, scopes...) }
	q := script(t, s)
	bundleGrant := wire.SkillBundlePermission(q.Lane, q.Skill, q.BundleDigest)
	passport := delegate("computer:ephemeral:exec", "tool:run_skill_script", "skill:example", bundleGrant)
	runtimeWorkload := workload(identity.Runtime, identity.Computerd)
	gatewayWorkload := workload(identity.Gateway, identity.Computerd)
	manual := userControl(session, "computer:personal:desktop")
	request := func(path string, body any, owner api.Scope, boundSession, token, delegation string, want int) *httptest.ResponseRecorder {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Lamp-Tenant", base64.RawURLEncoding.EncodeToString([]byte(owner.TenantID)))
		req.Header.Set("X-Lamp-User", base64.RawURLEncoding.EncodeToString([]byte(owner.UserID)))
		req.Header.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(boundSession)))
		req.Header.Set(identity.PassportHeader, delegation)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("%s: got %d, want %d", path, res.Code, want)
		}
		return res
	}
	path := "/v1/hands/run"
	wake := wire.SpeculativeWakeRequest{SessionID: session, AgentID: api.DefaultAgentID, AgentVersion: 1, HoldMS: 90000}
	wakeGrant, err := keys[identity.Runtime].MintSpeculativeWake(alice, wake)
	if err != nil {
		t.Fatal(err)
	}
	request(wire.SpeculativeWakePath, wake, alice, session, runtimeWorkload, passport, 403)
	request(wire.SpeculativeWakePath, wake, alice, session, gatewayWorkload, manual, 403)
	request(wire.SpeculativeWakePath, wake, bob, session, runtimeWorkload, wakeGrant, 403)
	request(wire.SpeculativeWakePath, wake, alice, "other-session", runtimeWorkload, wakeGrant, 403)
	request(path, q, alice, session, runtimeWorkload, wakeGrant, 403)
	request("/v1/hands/sandbox-lease/acquire", wire.SandboxLeaseRequest{SessionID: session, RunID: run, Epoch: 8}, alice, session, runtimeWorkload, wakeGrant, 403)
	request("/v1/hands/desktop", wire.DesktopRequest{Action: "start", SessionID: session, AgentID: api.DefaultAgentID, AgentVersion: 1}, alice, session, runtimeWorkload, wakeGrant, 403)
	request(wire.SpeculativeWakePath, struct {
		wire.SpeculativeWakeRequest
		Command string `json:"command"`
	}{wake, "pwd"}, alice, session, runtimeWorkload, wakeGrant, 400)
	wake.HoldMS++
	request(wire.SpeculativeWakePath, wake, alice, session, runtimeWorkload, wakeGrant, 403)
	snapPath := "/v1/hands/workspace/snapshot"
	capture := wire.SnapshotRequest{Action: "capture", SessionID: session, AgentID: api.DefaultAgentID, AgentVersion: 1, OperationID: "job-base"}
	request(snapPath, capture, alice, session, runtimeWorkload, passport, 403)
	captureGrant := delegate(wire.SnapshotScope)
	request(snapPath, capture, alice, session, runtimeWorkload, captureGrant, 200)
	restore := wire.SnapshotRequest{Action: "restore", SessionID: session, AgentID: api.DefaultAgentID, AgentVersion: 1, OperationID: "rewind", TargetDigest: strings.Repeat("a", 64), SafetyDigest: strings.Repeat("b", 64)}
	request(snapPath, restore, alice, session, runtimeWorkload, captureGrant, 403)
	fence := restore
	fence.Action, fence.AbandonAction = "abandon", "restore"
	request(snapPath, fence, alice, session, runtimeWorkload, captureGrant, 403)
	request(snapPath, fence, alice, session, gatewayWorkload, userControl(session, wire.ManualSnapshotScope(restore)), 403)
	request(snapPath, fence, alice, session, gatewayWorkload, userControl(session, wire.ManualSnapshotScope(fence)), 200)
	request(snapPath, restore, alice, session, gatewayWorkload, userControl(session, wire.ManualSnapshotScope(restore)), 409)
	purgePath := "/v1/hands/workspace/purge"
	purgeRequest := wire.PurgeWorkspaceRequest{SessionID: session}
	purgeGrant := userControl(session, wire.PurgeWorkspaceScope)
	request(purgePath, purgeRequest, alice, session, runtimeWorkload, delegate("computer:personal:*"), 403)
	request(purgePath, purgeRequest, alice, session, gatewayWorkload, manual, 403)
	request(purgePath, wire.PurgeWorkspaceRequest{SessionID: "another-task"}, alice, session, gatewayWorkload, purgeGrant, 403)
	request(purgePath, purgeRequest, alice, session, gatewayWorkload, purgeGrant, 200)
	resetPath := "/v1/hands/computer/reset"
	resetRequest := wire.ResetComputerRequest{OperationID: "user-reset"}
	request(resetPath, resetRequest, alice, session, runtimeWorkload, delegate("computer:personal:*"), 403)
	request(resetPath, resetRequest, alice, session, gatewayWorkload, purgeGrant, 403)
	request(resetPath, resetRequest, alice, session, gatewayWorkload, userControl(session, wire.ResetComputerScope), 200)
	noSession := q
	noSession.SessionID = ""
	request(path, noSession, alice, session, runtimeWorkload, passport, 403)
	missing := q
	missing.AgentID, missing.AgentVersion = "", 0
	request(path, missing, alice, session, runtimeWorkload, passport, 400)
	request(path, q, alice, session, "legacy-token", passport, 401)
	request(path, q, alice, session, workload(identity.Runtime, identity.Gateway), passport, 401)
	request(path, q, alice, session, runtimeWorkload, "", 403)
	request(path, q, bob, session, runtimeWorkload, passport, 403)
	request(path, q, alice, "other-session", runtimeWorkload, passport, 403)
	otherSession := q
	otherSession.SessionID, otherSession.SessionKind, otherSession.SessionTitle = "another-task", "TASK_SUBSESSION", "metadata for another session"
	request(path, otherSession, alice, session, runtimeWorkload, passport, 403)
	for _, ref := range []struct {
		id      string
		version int
	}{{"operator", 1}, {api.DefaultAgentID, 2}} {
		changed := q
		changed.AgentID, changed.AgentVersion = ref.id, ref.version
		request(path, changed, alice, session, runtimeWorkload, passport, 403)
		request("/v1/hands/jobs/attach-or-start", wire.StartJobRequest{SessionID: session, OperationID: "bad-agent", Run: changed}, alice, session, runtimeWorkload, passport, 403)
	}
	request(path, q, alice, session, gatewayWorkload, passport, 403)
	request(path, q, alice, session, runtimeWorkload, manual, 403)
	request(path, q, alice, session, runtimeWorkload, delegate("computer:ephemeral:exec", "tool:run_skill_script", "skill:other"), 403)
	request(path, q, alice, session, runtimeWorkload, delegate("computer:ephemeral:exec", "skill:example"), 403)
	// An exact grant remains necessary even when both lanes are independently allowed.
	lanes := delegate("computer:ephemeral:exec", "computer:personal:exec", "tool:run_skill_script", "skill:example", bundleGrant)
	changed := q
	changed.BundleDigest = "sha256:" + strings.Repeat("a", 64)
	request(path, changed, alice, session, runtimeWorkload, lanes, 403)
	changed = q
	changed.Lane = wire.PersonalLane
	request(path, changed, alice, session, runtimeWorkload, lanes, 403)
	for _, invalid := range []map[string]any{
		{"skill_name": q.Skill, "script_rel_path": q.Path, "sandbox_lane": q.Lane, "bundle_digest": q.BundleDigest, "script": "print(1)"},
		{"lane": q.Lane, "language": "python", "script": "print(1)"},
		{"skill_name": q.Skill, "script_rel_path": q.Path, "bundle_digest": q.BundleDigest},
	} {
		invalid["session_id"], invalid["agent_id"], invalid["agent_version"] = session, q.AgentID, q.AgentVersion
		request(path, invalid, alice, session, runtimeWorkload, passport, 400)
		request("/v1/hands/jobs/attach-or-start", map[string]any{"session_id": session, "idempotency_key": "raw", "run": invalid}, alice, session, runtimeWorkload, passport, 400)
	}
	request(path, q, alice, session, runtimeWorkload, passport, 200)
	jobReq := wire.StartJobRequest{SessionID: session, OperationID: "test-skill", Run: q}
	jobURL := "/v1/hands/jobs/attach-or-start"
	var job wire.JobReceipt
	out := request(jobURL, jobReq, alice, session, runtimeWorkload, passport, 200)
	if err := json.Unmarshal(out.Body.Bytes(), &job); err != nil || job.ID == "" || job.BundleDigest != q.BundleDigest || job.Lane != q.Lane {
		t.Fatal("script receipt missing authorized bundle or lane", err)
	}
	poll := wire.GetJobRequest{SessionID: session, JobID: job.ID}
	for _, disallowed := range []string{
		wire.SkillBundlePermission(q.Lane, q.Skill, "sha256:"+strings.Repeat("a", 64)),
		wire.SkillBundlePermission(wire.PersonalLane, q.Skill, q.BundleDigest),
	} {
		token := delegate("computer:ephemeral:exec", "computer:personal:exec", "tool:run_skill_script", "skill:example", disallowed)
		request(jobURL, jobReq, alice, session, runtimeWorkload, token, 403)
		request("/v1/hands/jobs/get", poll, alice, session, runtimeWorkload, token, 403)
	}
	for deadline := time.Now().Add(3 * time.Second); ; {
		out = request("/v1/hands/jobs/get", poll, alice, session, runtimeWorkload, passport, 200)
		if err := json.Unmarshal(out.Body.Bytes(), &job); err != nil {
			t.Fatal(err)
		}
		if job.Status == wire.JobSucceeded {
			break
		}
		if job.Status != wire.JobRunning || time.Now().After(deadline) {
			t.Fatalf("job failed to finish: %s", job.Status)
		}
		time.Sleep(5 * time.Millisecond)
	}

	q.Lane = wire.PersonalLane
	request(path, q, alice, session, runtimeWorkload, passport, 403)
	inspect := delegate("computer:personal:exec", "tool:computer_terminal")
	inspectOnly := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, Action: "exec", Command: "ls", Args: []string{"--", "docs"}}
	request("/v1/hands/desktop", inspectOnly, alice, session, runtimeWorkload, inspect, 200)
	inspectOnly.Args = []string{"-R", "/"}
	request("/v1/hands/desktop", inspectOnly, alice, session, runtimeWorkload, inspect, 403)
	request("/v1/hands/jobs/attach-or-start", wire.StartJobRequest{SessionID: session, OperationID: "op", Desktop: &inspectOnly}, alice, session, runtimeWorkload, inspect, 403)
	browserPath := "/v1/hands/jobs/attach-or-start"
	browser := wire.StartJobRequest{SessionID: session, OperationID: "browser-op", Desktop: &wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "click", Selector: "#next"}}
	click := delegate("computer:personal:browser", "tool:computer_browser_click")
	forged := *browser.Desktop
	forged.SessionID, forged.RunID, forged.OperationID = session, "another-run", browser.OperationID
	request("/v1/hands/desktop", forged, alice, session, runtimeWorkload, click, 403)
	request(browserPath, wire.StartJobRequest{OperationID: browser.OperationID, SessionID: session, Desktop: &forged}, alice, session, runtimeWorkload, click, 403)
	forged.RunID = run
	request(browserPath, wire.StartJobRequest{OperationID: "different", SessionID: session, Desktop: &forged}, alice, session, runtimeWorkload, click, 403)
	forged.Action, forged.Text = "select", "quarter"
	request("/v1/hands/desktop", forged, alice, session, runtimeWorkload, click, 403)
	selectGrant := delegate("computer:personal:browser", "tool:computer_browser_select")
	request("/v1/hands/desktop", forged, alice, session, runtimeWorkload, selectGrant, 200)
	forged.Method = "Page.getNavigationHistory"
	request("/v1/hands/desktop", forged, alice, session, runtimeWorkload, selectGrant, 400)
	desktopPath := "/v1/hands/desktop"
	guiShot := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session,
		Action: wire.DesktopSnapshotAction, DesktopSnapshot: &wire.DesktopSnapshotOptions{Width: 320}}
	guiRead := delegate(wire.DesktopGUIScope, "tool:computer_desktop_snapshot")
	guiInput := delegate(wire.DesktopGUIScope, "tool:computer_desktop_action")
	for _, grant := range []string{click, guiInput, delegate("computer:personal:desktop", "tool:computer_desktop_snapshot")} {
		request(desktopPath, guiShot, alice, session, runtimeWorkload, grant, 403)
	}
	request(desktopPath, guiShot, alice, session, gatewayWorkload, manual, 403)
	request(desktopPath, guiShot, alice, session, runtimeWorkload, guiRead, 200)
	guiClick := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session,
		Action: wire.DesktopInputAction, DesktopAction: &wire.DesktopActionRequest{Action: "hotkey", Keys: []string{"ctrl", "s"}}}
	guiJob := wire.StartJobRequest{SessionID: session, OperationID: "desktop-op", Desktop: &guiClick}
	request(jobURL, guiJob, alice, session, runtimeWorkload, guiRead, 403)
	acceptedGUI := request(jobURL, guiJob, alice, session, runtimeWorkload, guiInput, 200)
	var guiReceipt wire.JobReceipt
	if err := json.Unmarshal(acceptedGUI.Body.Bytes(), &guiReceipt); err != nil || guiReceipt.ID == "" {
		t.Fatal("missing desktop job", err)
	}
	guiPoll := wire.GetJobRequest{SessionID: session, JobID: guiReceipt.ID}
	request("/v1/hands/jobs/get", guiPoll, alice, session, runtimeWorkload, guiRead, 403)
	for deadline := time.Now().Add(3 * time.Second); guiReceipt.Status == wire.JobRunning && time.Now().Before(deadline); {
		result := request("/v1/hands/jobs/get", guiPoll, alice, session, runtimeWorkload, guiInput, 200)
		if err := json.Unmarshal(result.Body.Bytes(), &guiReceipt); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if data, err := wire.DesktopJobOutput(guiReceipt); err != nil || string(data) != `{"ok":true}` {
		t.Fatalf("desktop job: %s, %s, %v", guiReceipt.Status, data, err)
	}
	request(jobURL, guiJob, alice, session, runtimeWorkload, guiInput, 200)
	guiClick.DesktopAction = &wire.DesktopActionRequest{Action: "hotkey", Keys: []string{"ctrl", "o"}}
	request(jobURL, guiJob, alice, session, runtimeWorkload, guiInput, 409)
	workflow := wire.RunRequest{SessionID: session, AgentID: api.DefaultAgentID, AgentVersion: 1, Lane: wire.PersonalLane,
		BrowserWorkflow: true, Skill: "report", Path: browserflow.ScriptPath, BundleDigest: q.BundleDigest,
		TargetDomains: []string{"example.org"}, Stdin: json.RawMessage(`{}`), RunID: run, OperationID: "workflow"}
	workflowGrants := []string{"computer:personal:exec", "tool:run_skill_script", "skill:report", wire.SkillBundlePermission(workflow.Lane, workflow.Skill, workflow.BundleDigest)}
	request(path, workflow, alice, session, runtimeWorkload, delegate(workflowGrants...), 403)
	workflow.RunID = "another-run"
	request(path, workflow, alice, session, runtimeWorkload, delegate(append(workflowGrants, "computer:personal:browser")...), 403)
	leasePath := "/v1/hands/sandbox-lease/"
	epoch := leaseEpoch.Load()
	runLease := wire.SandboxLeaseRequest{RunID: run, SessionID: session, Epoch: epoch}
	request(leasePath+wire.LeaseAcquire, runLease, alice, session, gatewayWorkload, manual, 403)
	request(leasePath+wire.LeaseAcquire, runLease, alice, session, runtimeWorkload, passport, 403)
	request(leasePath+wire.LeaseAcquire, runLease, bob, session, runtimeWorkload, click, 403)
	for _, forged := range []wire.SandboxLeaseRequest{
		{RunID: "other", SessionID: session, Epoch: epoch},
		{RunID: run, SessionID: "other", Epoch: epoch},
		{RunID: run, SessionID: session, Epoch: epoch + 1},
	} {
		request(leasePath+wire.LeaseAcquire, forged, alice, session, runtimeWorkload, click, 403)
		request(leasePath+wire.LeaseRelease, forged, alice, session, runtimeWorkload, click, 403)
	}
	request(leasePath+wire.LeaseAcquire, runLease, alice, session, runtimeWorkload, guiInput, 200)
	request(leasePath+wire.LeaseRenew, runLease, alice, session, runtimeWorkload, click, 200)
	viewPage := delegate("computer:personal:browser", "tool:computer_browser_snapshot")
	request(browserPath, browser, alice, session, runtimeWorkload, viewPage, 403)
	accepted := request(browserPath, browser, alice, session, runtimeWorkload, click, 200)
	var browserJob wire.JobReceipt
	if err := json.Unmarshal(accepted.Body.Bytes(), &browserJob); err != nil || browserJob.ID == "" {
		t.Fatal("missing browser job", err)
	}
	getBrowser := wire.GetJobRequest{SessionID: session, JobID: browserJob.ID}
	specialist := delegateAs("operator", 2, "computer:personal:browser", "tool:computer_browser_click")
	request("/v1/hands/jobs/get", getBrowser, alice, session, runtimeWorkload, specialist, 403)
	specialistJob := browser
	specialistJob.OperationID = "specialist-browser-op"
	request(browserPath, specialistJob, alice, session, runtimeWorkload, specialist, 403)
	specialistDesktop := *browser.Desktop
	specialistDesktop.AgentID, specialistDesktop.AgentVersion = "operator", 2
	specialistJob.Desktop = &specialistDesktop
	response := request(browserPath, specialistJob, alice, session, runtimeWorkload, specialist, 200)
	var specialistReceipt wire.JobReceipt
	if err := json.Unmarshal(response.Body.Bytes(), &specialistReceipt); err != nil || specialistReceipt.AgentID != "operator" || specialistReceipt.AgentVersion != 2 {
		t.Fatal("job lost passport's agent", err)
	}
	foreignJob := wire.GetJobRequest{SessionID: session, JobID: specialistReceipt.ID}
	request("/v1/hands/jobs/get", foreignJob, alice, session, runtimeWorkload, click, 403)
	request("/v1/hands/jobs/get", foreignJob, alice, session, runtimeWorkload, delegateAs("operator", 1, "computer:personal:browser", "tool:computer_browser_click"), 403)
	request("/v1/hands/jobs/get", foreignJob, alice, session, runtimeWorkload, specialist, 200)
	request("/v1/hands/jobs/get", getBrowser, alice, session, runtimeWorkload, viewPage, 403)
	request(browserPath, browser, bob, session, runtimeWorkload, click, 403)
	validLease.Store(false)
	request(desktopPath, guiShot, alice, session, runtimeWorkload, guiRead, 403)
	request("/v1/hands/jobs/get", guiPoll, alice, session, runtimeWorkload, guiInput, 403)
	request(browserPath, browser, alice, session, runtimeWorkload, click, 403)
	request("/v1/hands/jobs/get", getBrowser, alice, session, runtimeWorkload, click, 403)
	epoch = leaseEpoch.Add(1)
	validLease.Store(true)
	replacement := delegate("computer:personal:browser", "tool:computer_browser_click")
	replacementLease := runLease
	replacementLease.Epoch = epoch
	request(leasePath+wire.LeaseRenew, runLease, alice, session, runtimeWorkload, click, 403)
	request(leasePath+wire.LeaseAcquire, replacementLease, alice, session, runtimeWorkload, replacement, 200)
	request(leasePath+wire.LeaseRelease, replacementLease, alice, session, runtimeWorkload, click, 403)
	request(leasePath+wire.LeaseRelease, runLease, alice, session, runtimeWorkload, click, 200)
	request(leasePath+wire.LeaseRenew, replacementLease, alice, session, runtimeWorkload, replacement, 200)
	request(leasePath+wire.LeaseRelease, replacementLease, alice, session, runtimeWorkload, replacement, 200)
	request(browserPath, browser, alice, session, runtimeWorkload, click, 403)
	reattached := request(browserPath, browser, alice, session, runtimeWorkload, replacement, 200)
	var resumed wire.JobReceipt
	if err := json.Unmarshal(reattached.Body.Bytes(), &resumed); err != nil || resumed.ID != browserJob.ID {
		t.Fatal("lease takeover failed to attach to the original job", err)
	}
	request("/v1/hands/jobs/get", getBrowser, alice, session, runtimeWorkload, replacement, 200)
	validLease.Store(false)
	q.Lane = wire.WorkerLane
	request(path, q, alice, session, runtimeWorkload, passport, 403)
	if len(driver.runs) != 2 {
		t.Fatalf("driver executed %d times", len(driver.runs))
	}

	path = "/v1/hands/desktop"
	qd := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "view"}
	request(path, qd, alice, session, gatewayWorkload, userControl(session, "computer:personal:status"), 403)
	res := request(path, qd, alice, session, gatewayWorkload, manual, 200)
	var receipt wire.DesktopResult
	if err = json.Unmarshal(res.Body.Bytes(), &receipt); err != nil || receipt.LeaseID == "" {
		t.Fatal("missing lease", err)
	}
	qd = wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "release", LeaseID: receipt.LeaseID}
	request(path, qd, alice, "other-session", gatewayWorkload, userControl("other-session", wire.ReleaseDesktopScope), 403)
	request(path, qd, alice, session, gatewayWorkload, manual, 403)
	request(path, qd, alice, session, gatewayWorkload, userControl(session, wire.ReleaseDesktopScope), 200)
}
