package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func testPNGBytes(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, color.RGBA{R: 12, G: 34, B: 56, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func newBusinessPaaSFixture(t *testing.T, managed bool, allowed ...string) (*service, http.Handler, *store.Memory, api.Scope, string, harness.Session) {
	t.Helper()
	ctx := t.Context()
	if len(allowed) == 0 {
		allowed = []string{"agent-a"}
	}
	repo := store.NewMemory()
	agents := repo.AgentRegistry()
	appKey := "app-key-" + newUUID() + "-0123456789abcdef"
	owner := api.Scope{TenantID: "app.biz", UserID: "cust-1"}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	s := &service{
		roles:            Roles{Gateway: true, Harness: true, Realtime: true},
		repo:             repo,
		runs:             repo,
		workbenchHistory: repo,
		agents:           agents,
		artifacts:        artifacts.NewMemoryWithSessions(repo),
		media:            mediaVolume{directory: t.TempDir()},
		access:           studioAccess(),
		config:           Config{Storage: StorageConfig{Driver: "memory"}, MaxBotHops: 3},
		tenantApps: &tenantAppRegistry{apps: map[string]tenantApp{
			"biz": {
				appPolicy: appPolicy{ID: "biz", Allowed: allowed, Managed: managed},
				settings:  TenantAppConfig{ID: "biz", Status: "ACTIVE"},
				key:       sha256.Sum256([]byte(appKey)),
			},
		}},
	}
	s.access.userAuthority = keys[identity.Gateway]
	s.access.signingKey = bytes.Repeat([]byte{7}, 32)
	for _, aid := range allowed {
		if _, err := agents.Create(ctx, owner, registry.Definition{ID: aid, Visibility: registry.Private, Archetype: registry.Companion}, registry.Version{SystemPrompt: "Helper."}); err != nil {
			t.Fatal(err)
		}
		if _, err := agents.Install(ctx, owner, aid, registry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	msg := store.ExternalMessage{
		Owner: owner, AppID: "biz", AgentID: allowed[0],
		ExternalSessionKey: "cust-1:room-1", ExternalMessageID: "msg-seed",
		Text: "seed", UpsertSession: true, Topology: "DIRECT", DeliveryMode: store.IngestOnly,
		Participant: api.Participant{ActorID: "cust-1", ActorType: "HUMAN", DisplayName: "Customer"},
	}
	rec, err := repo.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	room, err := repo.Get(ctx, owner, rec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	h := s.handler(func() bool { return true })
	return s, h, repo, owner, appKey, room
}

func TestBusinessPaaSManagedAppGuard(t *testing.T) {
	s, _, repo, owner, _, room := newBusinessPaaSFixture(t, true, "agent-a")
	run, err := repo.CreateRun(t.Context(), store.Run{ID: newUUID(), Owner: owner, SessionID: room.ID, Input: json.RawMessage(`{"text":"hi","participant":{"actor_id":"cust-1","actor_type":"HUMAN"}}`)})
	if err != nil {
		t.Fatal(err)
	}
	newReq := func(pattern, target string, actorType string) (*http.Request, *appPrincipal) {
		r := httptest.NewRequest("GET", target, nil)
		r.Pattern = pattern
		p := &appPrincipal{
			Policy:    appPolicy{ID: "biz", Allowed: []string{"agent-a"}, Managed: true},
			Owner:     owner,
			Actor:     "cust-1",
			ActorType: actorType,
		}
		if r.PathValue("session_id") == "" {
			r.SetPathValue("session_id", room.ID)
		}
		return r, p
	}

	allowedPatterns := []struct{ pattern, target string }{
		{"POST " + agentAPIPrefix + "/attachments", agentAPIPrefix + "/attachments"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/artifacts", agentAPIPrefix + "/sessions/" + room.ID + "/artifacts"},
		{"GET " + agentAPIPrefix + "/sessions/{session_id}/artifacts/{ref}", agentAPIPrefix + "/sessions/" + room.ID + "/artifacts/a1"},
		{"GET " + agentAPIPrefix + "/sessions/{session_id}/artifacts/{ref}/access", agentAPIPrefix + "/sessions/" + room.ID + "/artifacts/a1/access"},
		{"GET " + agentAPIPrefix + "/sessions/{session_id}/tool-results/{ref}", agentAPIPrefix + "/sessions/" + room.ID + "/tool-results/c1"},
		{"GET " + agentAPIPrefix + "/canvases/{canvas_id}", agentAPIPrefix + "/canvases/" + newUUID() + "?session_id=" + room.ID},
		{"PUT " + agentAPIPrefix + "/canvases/{canvas_id}", agentAPIPrefix + "/canvases/" + newUUID() + "?session_id=" + room.ID},
		{"GET " + agentAPIPrefix + "/canvases/{canvas_id}/revisions", agentAPIPrefix + "/canvases/" + newUUID() + "/revisions?session_id=" + room.ID},
		{"GET " + agentAPIPrefix + "/sessions/{session_id}/plan", agentAPIPrefix + "/sessions/" + room.ID + "/plan"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/steer", agentAPIPrefix + "/sessions/" + room.ID + "/steer"},
		{"GET " + agentAPIPrefix + "/sessions/{session_id}/queue", agentAPIPrefix + "/sessions/" + room.ID + "/queue"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/queue", agentAPIPrefix + "/sessions/" + room.ID + "/queue"},
		{"PATCH " + agentAPIPrefix + "/sessions/{session_id}/queue/{item_id}", agentAPIPrefix + "/sessions/" + room.ID + "/queue/i1"},
		{"DELETE " + agentAPIPrefix + "/sessions/{session_id}/queue/{item_id}", agentAPIPrefix + "/sessions/" + room.ID + "/queue/i1"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/queue/{item_id}/promote-to-steer", agentAPIPrefix + "/sessions/" + room.ID + "/queue/i1/promote-to-steer"},
		{"POST " + agentAPIPrefix + "/runs/{run_id}/hitl", agentAPIPrefix + "/runs/" + run.ID + "/hitl"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/calls", agentAPIPrefix + "/sessions/" + room.ID + "/calls"},
		{"DELETE " + agentAPIPrefix + "/sessions/{session_id}/calls/{call_id}", agentAPIPrefix + "/sessions/" + room.ID + "/calls/" + newUUID()},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/runs/{run_id}/previews/{preview_id}/open", agentAPIPrefix + "/sessions/" + room.ID + "/runs/" + run.ID + "/previews/1/open"},
		{"GET " + agentAPIPrefix + "/sessions/{session_id}/computer", agentAPIPrefix + "/sessions/" + room.ID + "/computer"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/start", agentAPIPrefix + "/sessions/" + room.ID + "/computer/start"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/stop", agentAPIPrefix + "/sessions/" + room.ID + "/computer/stop"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/pause", agentAPIPrefix + "/sessions/" + room.ID + "/computer/pause"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/view", agentAPIPrefix + "/sessions/" + room.ID + "/computer/view"},
		{"POST " + agentAPIPrefix + "/sessions/{session_id}/computer/takeover", agentAPIPrefix + "/sessions/" + room.ID + "/computer/takeover"},
		{"DELETE " + agentAPIPrefix + "/sessions/{session_id}/computer/leases/{lease_id}", agentAPIPrefix + "/sessions/" + room.ID + "/computer/leases/l1"},
		{"GET " + memoryStudioPrefix + "/core", memoryStudioPrefix + "/core"},
		{"PUT " + memoryStudioPrefix + "/core", memoryStudioPrefix + "/core"},
		{"GET " + memoryStudioPrefix + "/items", memoryStudioPrefix + "/items"},
		{"POST " + memoryStudioPrefix + "/items", memoryStudioPrefix + "/items"},
		{"DELETE " + memoryStudioPrefix + "/items/{memory_id}", memoryStudioPrefix + "/items/" + newUUID()},
		{"GET " + memoryStudioPrefix + "/evidence", memoryStudioPrefix + "/evidence"},
		{"GET " + memoryStudioPrefix + "/{memory_id}/evidence", memoryStudioPrefix + "/" + newUUID() + "/evidence"},
	}
	for _, tc := range allowedPatterns {
		r, p := newReq(tc.pattern, tc.target, "HUMAN")
		r.SetPathValue("session_id", "")
		if tc.pattern == "POST "+agentAPIPrefix+"/attachments" || tc.pattern == "GET "+memoryStudioPrefix+"/core" || tc.pattern == "PUT "+memoryStudioPrefix+"/core" || tc.pattern == "GET "+memoryStudioPrefix+"/items" || tc.pattern == "POST "+memoryStudioPrefix+"/items" || tc.pattern == "DELETE "+memoryStudioPrefix+"/items/{memory_id}" || tc.pattern == "GET "+memoryStudioPrefix+"/evidence" || tc.pattern == "GET "+memoryStudioPrefix+"/{memory_id}/evidence" {
			// non-session route
		} else if tc.pattern == "GET "+agentAPIPrefix+"/canvases/{canvas_id}" || tc.pattern == "PUT "+agentAPIPrefix+"/canvases/{canvas_id}" || tc.pattern == "GET "+agentAPIPrefix+"/canvases/{canvas_id}/revisions" {
			r.SetPathValue("canvas_id", newUUID())
		} else if tc.pattern == "POST "+agentAPIPrefix+"/runs/{run_id}/hitl" {
			r.SetPathValue("run_id", run.ID)
		} else {
			r.SetPathValue("session_id", room.ID)
		}
		if err := s.guardAppRoute(r, p); err != nil {
			t.Errorf("managed HUMAN denied on %s: %v", tc.pattern, err)
		}
	}

	// Non-HUMAN actors must be denied on managed memory routes.
	for _, p := range []string{
		"GET " + memoryStudioPrefix + "/core",
		"PUT " + memoryStudioPrefix + "/core",
		"GET " + memoryStudioPrefix + "/items",
		"POST " + memoryStudioPrefix + "/items",
		"DELETE " + memoryStudioPrefix + "/items/{memory_id}",
		"GET " + memoryStudioPrefix + "/evidence",
		"GET " + memoryStudioPrefix + "/{memory_id}/evidence",
	} {
		r, pr := newReq(p, memoryStudioPrefix+"/core", "AGENT")
		r.SetPathValue("session_id", "")
		if err := s.guardAppRoute(r, pr); !errors.Is(err, api.ErrForbidden) {
			t.Errorf("managed AGENT allowed on %s: %v", p, err)
		}
	}

	// Privileged routes stay strictly forbidden for managed apps.
	denied := []string{
		"POST " + agentAPIPrefix + "/agents",
		"POST " + agentAPIPrefix + "/agents/{agent_id}/versions",
		"POST " + agentAPIPrefix + "/me/agents/{agent_id}/install",
		"POST " + agentAPIPrefix + "/auth/token",
		"GET " + evolutionPrefix + "/campaigns",
		"POST " + evolutionPrefix + "/trigger",
		"GET " + pluginPrefix,
		"POST " + pluginPrefix + "/install",
		"GET " + interopManagement,
		"PUT " + interopManagement,
		"POST " + agentAPIPrefix + "/skills/import",
		"GET " + agentAPIPrefix + "/skills",
		"PUT " + agentAPIPrefix + "/triggers/{trigger_id}",
		"POST /v1/eval/harvest",
	}
	for _, pat := range denied {
		r, pr := newReq(pat, agentAPIPrefix+"/agents", "HUMAN")
		r.SetPathValue("session_id", "")
		if err := s.guardAppRoute(r, pr); !errors.Is(err, api.ErrForbidden) {
			t.Errorf("managed app allowed on forbidden route %s: %v", pat, err)
		}
	}
}

func TestBusinessPaaSAttachments(t *testing.T) {
	s, h, _, owner, appKey, room := newBusinessPaaSFixture(t, true, "agent-a")
	pngBytes := testPNGBytes(t)

	// Raw PNG upload succeeds through guardPublicJSON.
	req := httptest.NewRequest("POST", agentAPIPrefix+"/attachments", bytes.NewReader(pngBytes))
	req.Header.Set("Content-Type", "image/png")
	req.Header.Set("X-Lamp-App-Key", appKey)
	req.Header.Set("X-Lamp-User-ID", owner.UserID)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("raw upload status=%d body=%s", w.Code, w.Body)
	}
	var uploaded struct {
		ID   string `json:"attachment_id"`
		MIME string `json:"media_type"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &uploaded); err != nil || uploaded.ID == "" || uploaded.MIME != "image/png" {
		t.Fatalf("bad upload response: %s (%v)", w.Body, err)
	}

	// Multipart upload succeeds.
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	hdr := make(textproto.MIMEHeader)
	hdr.Set("Content-Disposition", `form-data; name="file"; filename="dot.png"`)
	hdr.Set("Content-Type", "image/png")
	part, err := mw.CreatePart(hdr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(pngBytes); err != nil {
		t.Fatal(err)
	}
	_ = mw.Close()
	req = httptest.NewRequest("POST", agentAPIPrefix+"/attachments", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Lamp-App-Key", appKey)
	req.Header.Set("X-Lamp-User-ID", owner.UserID)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("multipart upload status=%d body=%s", w.Code, w.Body)
	}

	// MIME mismatch and invalid bytes return 400.
	for _, ct := range []string{"image/jpeg", "image/gif", "text/plain"} {
		r := httptest.NewRequest("POST", agentAPIPrefix+"/attachments", bytes.NewReader(pngBytes))
		r.Header.Set("Content-Type", ct)
		r.Header.Set("X-Lamp-App-Key", appKey)
		r.Header.Set("X-Lamp-User-ID", owner.UserID)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("Content-Type %s expected 400, got %d %s", ct, rec.Code, rec.Body)
		}
	}

	// Artifact fallback in resolveExternalAttachment works for non-hex artifact IDs.
	ref, err := s.artifacts.Put(t.Context(), owner, room.ID, "image/png", pngBytes)
	if err != nil {
		t.Fatal(err)
	}
	att, err := s.resolveExternalAttachment(t.Context(), owner, room.ID, ref.ID)
	if err != nil || att.MIME != "image/png" || att.URI == "" {
		t.Fatalf("artifact fallback failed: %+v %v", att, err)
	}
}

func TestBusinessPaaSSessionPlan(t *testing.T) {
	_, h, repo, owner, appKey, room := newBusinessPaaSFixture(t, true, "agent-a")
	ctx := t.Context()

	get := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("X-Lamp-App-Key", appKey)
		r.Header.Set("X-Lamp-User-ID", owner.UserID)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	// No plan yet -> null.
	w := get(agentAPIPrefix + "/sessions/" + room.ID + "/plan")
	if w.Code != 200 {
		t.Fatalf("empty plan status=%d body=%s", w.Code, w.Body)
	}
	var empty struct {
		SessionID string       `json:"session_id"`
		RunID     string       `json:"run_id"`
		Plan      *plan.Ledger `json:"plan"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &empty); err != nil || empty.SessionID != room.ID || empty.Plan != nil {
		t.Fatalf("unexpected empty plan: %s %v", w.Body, err)
	}

	// Commit two runs with plans.
	makePlanRun := func(goal string) (store.Run, *plan.Ledger) {
		r, err := repo.CreateRun(ctx, store.Run{
			ID: newUUID(), Owner: owner, SessionID: room.ID,
			Input: json.RawMessage(`{"text":"go","participant":{"actor_id":"cust-1","actor_type":"HUMAN"}}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		claim, err := repo.ClaimRun(ctx, "w", time.Minute)
		if err != nil || claim == nil {
			t.Fatalf("claim failed: %v %v", claim, err)
		}
		l, err := plan.Replace(nil, room.ID, r.ID, plan.Write{Expected: 0, Goal: goal, Items: []plan.WriteItem{{ID: "step-1", Title: "Do work"}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.CommitRunStep(ctx, *claim, store.RunStep{Status: store.RunCompleted, Plan: l}); err != nil {
			t.Fatal(err)
		}
		return r, l
	}
	r1, _ := makePlanRun("First goal")
	r2, _ := makePlanRun("Second goal")

	// Latest returns r2.
	w = get(agentAPIPrefix + "/sessions/" + room.ID + "/plan")
	if w.Code != 200 {
		t.Fatalf("latest plan status=%d body=%s", w.Code, w.Body)
	}
	var got struct {
		RunID string       `json:"run_id"`
		Plan  *plan.Ledger `json:"plan"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Plan == nil || got.RunID != r2.ID || got.Plan.Goal != "Second goal" {
		t.Fatalf("expected second goal, got %s %v", w.Body, err)
	}

	// Explicit run_id returns r1.
	w = get(agentAPIPrefix + "/sessions/" + room.ID + "/plan?run_id=" + r1.ID)
	if w.Code != 200 {
		t.Fatalf("run plan status=%d body=%s", w.Code, w.Body)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Plan == nil || got.RunID != r1.ID || got.Plan.Goal != "First goal" {
		t.Fatalf("expected first goal, got %s %v", w.Body, err)
	}

	// Unknown query parameter rejected.
	if w := get(agentAPIPrefix + "/sessions/" + room.ID + "/plan?foo=bar"); w.Code != 400 {
		t.Fatalf("expected 400 for unknown query, got %d", w.Code)
	}
}

func TestBusinessPaaSSessionCalls(t *testing.T) {
	s, h, _, owner, appKey, room := newBusinessPaaSFixture(t, true, "agent-a")
	body, _ := json.Marshal(map[string]any{"mode": providers.Voice, "transport": "websocket"})
	req := httptest.NewRequest("POST", agentAPIPrefix+"/sessions/"+room.ID+"/calls", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Lamp-App-Key", appKey)
	req.Header.Set("X-Lamp-User-ID", owner.UserID)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("create session call status=%d body=%s", w.Code, w.Body)
	}
	var grant callAccess
	if err := json.Unmarshal(w.Body.Bytes(), &grant); err != nil || grant.CallID == "" || grant.Token == "" {
		t.Fatalf("bad call grant: %s %v", w.Body, err)
	}
	ticket, err := s.access.verify(grant.Token, grant.CallID, time.Now())
	if err != nil || ticket.SessionID != room.ID || ticket.Owner != owner || !ticket.Managed {
		t.Fatalf("ticket misbound: %+v %v", ticket, err)
	}

	// End session call.
	del := httptest.NewRequest("DELETE", agentAPIPrefix+"/sessions/"+room.ID+"/calls/"+grant.CallID, nil)
	del.Header.Set("X-Lamp-App-Key", appKey)
	del.Header.Set("X-Lamp-User-ID", owner.UserID)
	dw := httptest.NewRecorder()
	h.ServeHTTP(dw, del)
	if dw.Code != http.StatusNoContent {
		t.Fatalf("end session call status=%d body=%s", dw.Code, dw.Body)
	}
	// Repeat end is idempotent (204), unknown call ID returns 404.
	del2 := httptest.NewRequest("DELETE", agentAPIPrefix+"/sessions/"+room.ID+"/calls/"+grant.CallID, nil)
	del2.Header.Set("X-Lamp-App-Key", appKey)
	del2.Header.Set("X-Lamp-User-ID", owner.UserID)
	dw2 := httptest.NewRecorder()
	h.ServeHTTP(dw2, del2)
	if dw2.Code != http.StatusNoContent {
		t.Fatalf("expected 204 on idempotent repeat end, got %d", dw2.Code)
	}
	del3 := httptest.NewRequest("DELETE", agentAPIPrefix+"/sessions/"+room.ID+"/calls/not-a-uuid", nil)
	del3.Header.Set("X-Lamp-App-Key", appKey)
	del3.Header.Set("X-Lamp-User-ID", owner.UserID)
	dw3 := httptest.NewRecorder()
	h.ServeHTTP(dw3, del3)
	if dw3.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on invalid call ID, got %d", dw3.Code)
	}
}

func TestBusinessPaaSMemoryScoping(t *testing.T) {
	_, h, repo, owner, appKey, _ := newBusinessPaaSFixture(t, true, "agent-a")
	ctx := t.Context()
	// Seed a fact for another agent and a global fact under the same owner.
	if _, err := repo.PutFactStudio(ctx, harness.Memory{ID: newUUID(), Owner: owner, Scope: harness.AgentScoped, AgentID: "agent-b", Kind: harness.MemorySemantic, Fact: "other agent secret"}, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.PutFactStudio(ctx, harness.Memory{ID: newUUID(), Owner: owner, Scope: harness.UserGlobal, Kind: harness.MemorySemantic, Fact: "global fact"}, 5); err != nil {
		t.Fatal(err)
	}

	call := func(method, path string, input any, actorType string) *httptest.ResponseRecorder {
		var raw []byte
		if input != nil {
			raw, _ = json.Marshal(input)
		}
		r := httptest.NewRequest(method, path, bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Lamp-App-Key", appKey)
		r.Header.Set("X-Lamp-User-ID", owner.UserID)
		if actorType != "" {
			r.Header.Set("X-Lamp-Actor-Type", actorType)
			if actorType != "HUMAN" {
				r.Header.Set("X-Lamp-Actor-ID", "bot-1")
			}
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	// Core memory defaults to allowed agent-a.
	w := call("PUT", memoryStudioPrefix+"/core", map[string]any{"content": "# Identity\nPrefers concise replies."}, "HUMAN")
	if w.Code != 200 {
		t.Fatalf("put core status=%d body=%s", w.Code, w.Body)
	}
	var core studioCore
	if err := json.Unmarshal(w.Body.Bytes(), &core); err != nil || core.AgentID != "agent-a" {
		t.Fatalf("expected agent-a core, got %s %v", w.Body, err)
	}
	if w := call("GET", memoryStudioPrefix+"/core", nil, "HUMAN"); w.Code != 200 {
		t.Fatalf("get core status=%d body=%s", w.Code, w.Body)
	}
	if w := call("GET", memoryStudioPrefix+"/core?agent_id=agent-b", nil, "HUMAN"); w.Code != 403 {
		t.Fatalf("expected 403 for agent-b core, got %d", w.Code)
	}

	// Create item defaults to agent-a, rejects global and agent-b.
	if w := call("POST", memoryStudioPrefix+"/items", map[string]any{"fact": "Global denied", "scope": harness.UserGlobal}, "HUMAN"); w.Code != 403 {
		t.Fatalf("expected 403 for USER_GLOBAL create, got %d %s", w.Code, w.Body)
	}
	if w := call("POST", memoryStudioPrefix+"/items", map[string]any{"fact": "Foreign agent", "agent_id": "agent-b"}, "HUMAN"); w.Code != 403 {
		t.Fatalf("expected 403 for agent-b create, got %d", w.Code)
	}
	cw := call("POST", memoryStudioPrefix+"/items", map[string]any{"fact": "Likes morning summaries", "salience": 7}, "HUMAN")
	if cw.Code != 201 {
		t.Fatalf("create item status=%d body=%s", cw.Code, cw.Body)
	}
	var created studioItem
	if err := json.Unmarshal(cw.Body.Bytes(), &created); err != nil || created.AgentID != "agent-a" || created.Scope != harness.AgentScoped {
		t.Fatalf("unexpected created item: %s %v", cw.Body, err)
	}

	// List items returns only agent-a items.
	lw := call("GET", memoryStudioPrefix+"/items", nil, "HUMAN")
	if lw.Code != 200 {
		t.Fatalf("list items status=%d body=%s", lw.Code, lw.Body)
	}
	var page studioPage
	if err := json.Unmarshal(lw.Body.Bytes(), &page); err != nil || len(page.Items) != 1 || page.Items[0].ID != created.ID {
		t.Fatalf("expected only agent-a item, got %s %v", lw.Body, err)
	}
	if w := call("GET", memoryStudioPrefix+"/items?agent_id=agent-b", nil, "HUMAN"); w.Code != 403 {
		t.Fatalf("expected 403 for agent-b list, got %d", w.Code)
	}

	// Evidence read works for managed HUMAN.
	if w := call("GET", memoryStudioPrefix+"/evidence?memory_id="+created.ID, nil, "HUMAN"); w.Code != 200 {
		t.Fatalf("list evidence status=%d body=%s", w.Code, w.Body)
	}
	if w := call("GET", memoryStudioPrefix+"/"+created.ID+"/evidence", nil, "HUMAN"); w.Code != 200 {
		t.Fatalf("list evidence by path status=%d body=%s", w.Code, w.Body)
	}

	// Delete item succeeds.
	if w := call("DELETE", memoryStudioPrefix+"/items/"+created.ID, nil, "HUMAN"); w.Code != 204 {
		t.Fatalf("delete item status=%d body=%s", w.Code, w.Body)
	}

	// Non-HUMAN actor denied on managed memory routes.
	if w := call("GET", memoryStudioPrefix+"/items", nil, "AGENT"); w.Code != 403 {
		t.Fatalf("expected 403 for AGENT memory list, got %d", w.Code)
	}
}

func TestImportedSkillsList(t *testing.T) {
	for _, mode := range []string{"memory", "dir"} {
		t.Run(mode, func(t *testing.T) {
			s := &service{
				roles:  Roles{Gateway: true, Harness: true},
				access: studioAccess(),
			}
			if mode == "dir" {
				s.importedSkills.dir = t.TempDir()
			}
			h := s.handler(func() bool { return true })

			// Initially empty array (never null).
			w := studioRequest(t, h, "GET", agentAPIPrefix+"/skills", "owner", nil, 200)
			var list struct {
				Items []*skillImportReceipt `json:"items"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil || list.Items == nil || len(list.Items) != 0 {
				t.Fatalf("expected empty items array, got %s %v", w.Body, err)
			}

			for _, name := range []string{"zeta-helper", "alpha-helper"} {
				doc, err := skills.ParseAndNormalizeSkillMD(name, "---\nname: "+name+"\ndescription: Test skill "+name+"\n---\nBody\n")
				if err != nil {
					t.Fatal(err)
				}
				digest, err := doc.BundleDigest(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if err := s.importedSkills.save(t.Context(), studioOwner, doc, digest, false); err != nil {
					t.Fatal(err)
				}
			}

			w = studioRequest(t, h, "GET", agentAPIPrefix+"/skills", "owner", nil, 200)
			if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil || len(list.Items) != 2 {
				t.Fatalf("expected 2 skills, got %s %v", w.Body, err)
			}
			if list.Items[0].Name != "alpha-helper" || list.Items[1].Name != "zeta-helper" || list.Items[0].Status != "imported" || list.Items[0].BundleDigest == "" {
				t.Fatalf("unexpected skill order/receipts: %+v %+v", list.Items[0], list.Items[1])
			}

			// Owner isolation.
			w = studioRequest(t, h, "GET", agentAPIPrefix+"/skills", "other-user", nil, 200)
			if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil || len(list.Items) != 0 {
				t.Fatalf("other owner saw skills: %s %v", w.Body, err)
			}

			// Query string rejected.
			studioRequest(t, h, "GET", agentAPIPrefix+"/skills?limit=1", "owner", nil, 400)
		})
	}
}

func TestBusinessPaaSSessionComputerConflict(t *testing.T) {
	s, _, _, owner, appKey, room := newBusinessPaaSFixture(t, true, "agent-a")
	s.hands = &handsAdapter{}
	h := s.handler(func() bool { return true })
	req := httptest.NewRequest("GET", agentAPIPrefix+"/sessions/"+room.ID+"/computer?session_id="+newUUID(), nil)
	req.Header.Set("X-Lamp-App-Key", appKey)
	req.Header.Set("X-Lamp-User-ID", owner.UserID)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on conflicting session_id, got %d %s", w.Code, w.Body)
	}
}
