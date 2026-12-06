package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestSplitBusinessArtifactRoomParticipant(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	o := api.Scope{TenantID: "app.chat", UserID: "shared-room-owner"}
	key := strings.Repeat("z", 32)
	app := tenantApp{appPolicy: appPolicy{ID: "chat", Allowed: []string{api.DefaultAgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}, key: sha256.Sum256([]byte(key))}
	reg := &tenantAppRegistry{apps: map[string]tenantApp{"chat": app}}
	objects := artifacts.NewMemoryWithSessions(db)
	internal := strings.Repeat("i", 32)
	runtime := &service{roles: Roles{Harness: true}, repo: db, runs: db, artifacts: objects, tenantApps: reg, internalToken: internal}
	mux := http.NewServeMux()
	runtime.mountBrain(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	brain, err := newBrainClient(server.URL, internal)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.client.CloseIdleConnections)
	edge := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{signingKey: []byte(strings.Repeat("s", 32))}}
	public := http.NewServeMux()
	edge.mountAgentResources(public)
	front := httptest.NewServer(public)
	t.Cleanup(front.Close)
	call := func(method, path, actor, body string, want int) []byte {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, method, front.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if actor != "" {
			r.Header.Set("X-Lamp-App-Key", key)
			r.Header.Set("X-Lamp-User-ID", o.UserID)
			r.Header.Set("X-Lamp-Actor-ID", actor)
		}
		if body != "" {
			r.Header.Set("Content-Type", "application/pdf")
		}
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != want {
			t.Fatalf("%s artifact request as %q: HTTP %d, want %d: %.160s", method, actor, res.StatusCode, want, raw)
		}
		return raw
	}
	ingest := func(room, topology, actor, mode string) store.IngressReceipt {
		t.Helper()
		v, e := db.Ingress(ctx, store.ExternalMessage{AppID: "chat", Owner: o, Participant: api.Participant{ActorID: actor, ActorType: "HUMAN", DisplayName: actor}, AgentID: api.DefaultAgentID,
			ExternalSessionKey: room, ExternalMessageID: newUUID(), UpsertSession: true, Topology: topology, DeliveryMode: mode, Text: "hello"})
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	group := ingest("design", "GROUP", "sam", store.TriggerRun)
	ingest("design", "GROUP", "pat", store.IngestOnly)
	private := ingest("other", "DIRECT", "kim", store.IngestOnly)
	c, e := db.ClaimRun(ctx, "worker", time.Minute)
	if e != nil || c == nil || c.ID != group.RunID {
		t.Fatal("claim", e)
	}
	data := json.RawMessage(`{"type":"tool.result","step":1,"call_id":"call_1","tool_name":"lookup","result":{"rows":4}}`)
	if e = db.AppendRunEvent(ctx, *c, store.RunEvent{Type: "tool.result", Data: data}); e != nil {
		t.Fatal(e)
	}
	const body = "%PDF-1.7\nprivate design\n%%EOF"
	path := agentAPIPrefix + "/sessions/" + group.SessionID
	call("POST", path+"/artifacts", "kim", body, 403)
	var ref artifacts.Reference
	if err = json.Unmarshal(call("POST", path+"/artifacts", "sam", body, 201), &ref); err != nil || ref.ID == "" {
		t.Fatal("publication", err)
	}
	resource := path + "/artifacts/" + ref.ID
	call("GET", resource, "sam", "", 200)
	call("GET", resource, "pat", "", 200)
	call("GET", resource, "kim", "", 403)
	call("GET", resource+"/access", "kim", "", 403)
	results := path + "/tool-results/call_1?run_id=" + group.RunID
	call("GET", results, "sam", "", 200)
	call("GET", results, "kim", "", 403)
	if _, err := edge.agentResource(ctx, resourceQuery{artifactScope: artifactScope{Owner: o, Session: group.SessionID}, ID: ref.ID, Action: "range", Length: 3}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("actorless resource RPC: %v", err)
	}
	if _, err := edge.agentResource(ctx, resourceQuery{artifactScope: artifactScope{Owner: o, Session: group.SessionID, ActorID: "kim", ActorType: "HUMAN"}, ID: ref.ID, Action: "range", Length: 3}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("nonmember range RPC: %v", err)
	}
	direct := agentAPIPrefix + "/sessions/" + private.SessionID + "/artifacts"
	call("POST", direct, "kim", body, 201)
	call("GET", direct+"/"+ref.ID, "sam", "", 403)
	var link artifactLink
	if err = json.Unmarshal(call("GET", resource+"/access", "pat", "", 200), &link); err != nil || link.URL == "" {
		t.Fatal("media access ticket", err)
	}
	if got := string(call("GET", link.URL, "", "", 200)); got != body {
		t.Fatal("wrong artifact bytes")
	}
	call("GET", link.URL, "kim", "", 403)
	call("GET", link.URL, "sam", "", 403)
	call("GET", link.URL, "pat", "", 200)
	revoked := app
	revoked.Allowed = nil
	reg.apps["chat"] = revoked
	call("GET", link.URL, "", "", 403)
}
