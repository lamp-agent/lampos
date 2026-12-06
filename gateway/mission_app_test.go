package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestMissionAppIngressRestrictsRoomActorAndDecision(t *testing.T) {
	ctx := t.Context()
	repo := store.NewMemory()
	o := api.Scope{TenantID: "app.chat", UserID: "org-user"}
	var blocked store.Run
	prompt := store.Interaction{InteractionID: newUUID(), Kind: store.InteractionAsk, CallID: "ask", ToolName: "ask_user", Question: store.Question{Question: "Pick a title", AllowFreeform: true}}
	for i, r := range []struct{ room, actor string }{{"red", "sam"}, {"red", "pat"}, {"blue", "sam"}} {
		receipt, err := repo.Ingress(ctx, store.ExternalMessage{AppID: "chat", Owner: o, Participant: api.Participant{ActorID: r.actor, ActorType: "HUMAN", DisplayName: r.actor}, AgentID: api.DefaultAgentID,
			ExternalSessionKey: r.room, ExternalMessageID: newUUID(), UpsertSession: true, Topology: "GROUP", DeliveryMode: store.TriggerRun, Text: "work"})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			run, e := repo.ClaimRun(ctx, "worker", time.Minute)
			if e != nil || run == nil || run.ID != receipt.RunID {
				t.Fatal("claim", e)
			}
			cp, _ := json.Marshal(map[string]any{"interaction": prompt})
			blocked, e = repo.CommitRunStep(ctx, *run, store.RunStep{Status: store.RunWaitingUserInput, Checkpoint: cp})
			if e != nil {
				t.Fatal(e)
			}
		}
	}
	key := strings.Repeat("z", 32)
	reg := &tenantAppRegistry{apps: map[string]tenantApp{"chat": {appPolicy: appPolicy{ID: "chat", Allowed: []string{api.DefaultAgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}, key: sha256.Sum256([]byte(key))}}}
	svc := &service{roles: Roles{Gateway: true, Harness: true}, access: &access{}, runs: repo, repo: repo, tenantApps: reg}
	h := svc.handler(func() bool { return true })
	call := func(method, path, actor, body string, code int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("X-Lamp-App-Key", key)
		r.Header.Set("X-Lamp-User-ID", o.UserID)
		r.Header.Set("X-Lamp-Actor-ID", actor)
		r.Header.Set("X-Lamp-Actor-Type", "HUMAN")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%s want %d got %d: %s", path, code, w.Code, w.Body)
		}
		return w
	}
	p := agentAPIPrefix + "/mission-control?external_session_key=red"
	get := func(actor string) store.MissionSnapshot {
		t.Helper()
		w := call(http.MethodGet, p, actor, "", 200)
		var out store.MissionSnapshot
		if e := json.Unmarshal(w.Body.Bytes(), &out); e != nil {
			t.Fatal(e)
		}
		return out
	}
	treePath := agentAPIPrefix + "/runs/" + blocked.ID + "/trace-tree"
	var tree api.TraceTree
	reply := call("GET", treePath, "sam", "", 200)
	if err := json.Unmarshal(reply.Body.Bytes(), &tree); err != nil || tree.RootRunID != blocked.ID || len(tree.Nodes) != 1 || tree.Nodes[0].ParentRunID != "" || strings.Contains(reply.Body.String(), prompt.Question.Question) {
		t.Fatal("invalid trace tree", err, tree)
	}
	call("GET", treePath, "pat", "", 403)
	call("GET", treePath+"?actor_id=pat", "sam", "", 400)
	sam := get("sam")
	if len(sam.Active) != 1 || len(sam.Inbox) != 1 || sam.Inbox[0].Run != blocked.ID {
		t.Fatal("initiator", sam)
	}
	if pat := get("pat"); len(pat.Active) != 1 || pat.Active[0].ID == blocked.ID || len(pat.Inbox) != 0 {
		t.Fatal("other actor", pat)
	}
	decision, _ := json.Marshal(map[string]string{"call_id": prompt.CallID, "interaction_id": prompt.InteractionID, "freeform": "lamp"})
	action := agentAPIPrefix + "/runs/" + blocked.ID + "/respond"
	call("POST", action, "pat", string(decision), 403)
	call("POST", action, "sam", string(decision), 200)
	if sam = get("sam"); len(sam.Inbox) != 0 || len(sam.Active) != 1 || sam.Active[0].Status != store.RunQueued {
		t.Fatal("decision", sam)
	}
}
