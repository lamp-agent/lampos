package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestTenantAppGatewayAndRuntimeAuthority(t *testing.T) {
	// Keep both signed hops on the same monotonic timeline across host clock corrections.
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	storeDB := store.NewMemory()
	cfg := Config{TenantApps: []TenantAppConfig{
		{ID: "shop", Name: "Shop", APIKeyEnv: "SHOP", Allowed: []string{"dot-default"}},
		{ID: "other", Name: "Other", APIKeyEnv: "OTHER", Allowed: []string{"dot-default"}},
		{ID: "off", Name: "Disabled", APIKeyEnv: "OFF", Allowed: []string{"dot-default"}, Status: "DISABLED"},
	}}
	env := map[string]string{"SHOP": newUUID(), "OTHER": newUUID(), "OFF": newUUID()}
	back := &service{roles: Roles{Harness: true}, config: cfg, repo: storeDB, runs: storeDB, agents: storeDB.AgentRegistry(), runtimeAuthority: keys[identity.Runtime]}
	if err := back.initTenantApps(t.Context(), func(k string) string { return env[k] }); err != nil {
		t.Fatal(err)
	}
	rt := httptest.NewServer(back.handler(func() bool { return true }))
	defer rt.Close()
	brain, err := newBrainClient(rt.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}}
	router := edge.handler(func() bool { return true })
	ctx := t.Context()
	owner := api.Scope{TenantID: "app.shop", UserID: "account"}
	msg := store.ExternalMessage{Owner: owner, AppID: "shop", AgentID: "dot-default", ExternalSessionKey: "room", ExternalMessageID: "first", Topology: "GROUP", UpsertSession: true, Text: "hello", Participant: api.Participant{ActorID: "alice", DisplayName: "Alice", ActorType: "HUMAN"}}
	receipt, err := storeDB.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	msg.ExternalMessageID = "second"
	msg.Participant = api.Participant{ActorID: "bob", DisplayName: "Bob", ActorType: "HUMAN"}
	queued, err := storeDB.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	req := func(method, path, body string, headers http.Header, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header = headers.Clone()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s got %d want %d (%s)", method, path, w.Code, want, w.Body.String())
		}
		return w.Body.String()
	}
	raw := func(key, user, actor string) http.Header {
		h := http.Header{}
		h.Set("X-Lamp-App-Key", key)
		h.Set("X-Lamp-User-ID", user)
		h.Set("X-Lamp-Actor-ID", actor)
		return h
	}
	token := func(h http.Header) http.Header {
		t.Helper()
		resp := req("POST", agentAPIPrefix+"/auth/token", "", h, 200)
		var out struct {
			Token string `json:"access_token"`
		}
		if err := json.Unmarshal([]byte(resp), &out); err != nil || out.Token == "" {
			t.Fatal("token response missing")
		}
		if _, err := keys[identity.Gateway].VerifyAccess(out.Token); err == nil {
			t.Fatal("app token accepted as end-user")
		}
		return http.Header{"Authorization": {"Bearer " + out.Token}}
	}
	alice := token(raw(env["SHOP"], "account", "alice"))
	bob := token(raw(env["SHOP"], "account", "bob"))
	session := agentAPIPrefix + "/sessions/" + receipt.SessionID
	run := agentAPIPrefix + "/runs/" + receipt.RunID
	qrun := agentAPIPrefix + "/runs/" + queued.RunID
	for _, h := range []http.Header{alice, raw(env["SHOP"], "account", "alice")} {
		var info sessionInfo
		body := []byte(req("GET", session, "", h, 200))
		if err := json.Unmarshal(body, &info); err != nil || info.AppID != "shop" || info.ExternalSessionKey != "room" || info.Topology != "GROUP" {
			t.Fatal("missing session routing metadata")
		}
		var projection struct {
			Viewer api.SessionViewer `json:"viewer"`
		}
		if json.Unmarshal(body, &projection) != nil || projection.Viewer != (api.SessionViewer{TenantID: "app.shop", UserID: "account", AppID: "shop", ActorID: "alice", ActorType: "HUMAN"}) {
			t.Fatal("incorrect verified viewer")
		}
		req("GET", run, "", h, 200)
		req("GET", agentAPIPrefix+"/agents/disallowed", "", h, 403)
		req("GET", "/v1/agents", "", h, 401)
	}
	req("GET", session, "", token(raw(env["SHOP"], "account", "unrelated")), 403)
	agent := raw(env["SHOP"], "account", "alice")
	agent.Set("X-Lamp-Actor-Type", "AGENT")
	agentToken := token(agent)
	req("GET", session, "", agentToken, 403)
	// Both actors can belong to the same room. Only the original participant
	// can act on a specific run, even when their display identities coincide.
	passive := msg
	passive.ExternalMessageID = "same-name-participant"
	passive.Participant = api.Participant{ActorID: "alice", ActorType: "AGENT", DisplayName: "Assistant"}
	passive.DeliveryMode = store.IngestOnly
	if _, e := storeDB.Ingress(ctx, passive); e != nil {
		t.Fatal(e)
	}
	req("GET", session, "", agentToken, 200)
	req("POST", run+"/cancel", "", agentToken, 403)
	const vote = `{"rating":"negative","reason":"wrong_tool"}`
	for _, denied := range []http.Header{bob, agentToken} {
		req("POST", run+"/feedback", vote, denied, 403)
	}
	req("POST", run+"/feedback", vote, alice, 204)
	req("POST", run+"/feedback", vote, raw(env["SHOP"], "account", "alice"), 204)
	req("POST", run+"/feedback", `{"rating":"negative"}`, alice, 204)
	req("POST", run+"/feedback", `{"rating":"negative","reason":"incorrect_answer"}`, alice, 409)
	req("POST", run+"/feedback", vote, bob, 403)
	for _, h := range []http.Header{raw(env["OTHER"], "account", "alice"), raw(env["SHOP"], "another-account", "alice")} {
		req("GET", session, "", h, 404)
		req("GET", run, "", h, 404)
		req("POST", run+"/feedback", vote, h, 404)
	}
	req("GET", session, "", raw(env["OFF"], "account", "alice"), 401)
	req("GET", session, "", raw(newUUID(), "account", "alice"), 401)
	confused := alice.Clone()
	confused.Set("X-Lamp-Actor-ID", "bob")
	req("GET", session, "", confused, 401)
	req("POST", session+"/messages", `{"text":"x","external_message_id":"x","participant":{"actor_id":"bob","display_name":"Bob","actor_type":"HUMAN"}}`, alice, 403)
	req("POST", session+"/messages", `{"text":"x","external_message_id":"x","participant":{"actor_id":"alice","display_name":"Alice","actor_type":"SYSTEM"}}`, alice, 403)
	req("POST", agentAPIPrefix+"/agents", `{}`, alice, 403)
	req("DELETE", session, "", alice, 403)
	req("POST", run+"/hitl", `{"decision":"REJECT"}`, bob, 403)
	req("POST", run+"/respond", `{}`, bob, 403)
	req("POST", run+"/cancel", "", bob, 403)
	req("POST", run+"/cancel?clear_queue=true", "", alice, 403)
	req("DELETE", session+"/queue/"+queued.RunID, "", alice, 403)
	req("POST", qrun+"/cancel", "", bob, 200)
	req("POST", run+"/cancel", "", alice, 200)
	parent, err := storeDB.Get(ctx, owner, receipt.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	source, err := storeDB.History(ctx, owner, parent.ID, 0, 1)
	if err != nil || len(source) != 1 {
		t.Fatalf("parent event unavailable: %v", err)
	}
	child, err := harness.Spawn(parent, source[0], newUUID())
	if err != nil {
		t.Fatal(err)
	}
	childRun, err := storeDB.CreateChildRun(ctx, child, store.Run{ID: newUUID(), Owner: owner, SessionID: child.ID, Input: json.RawMessage(`{"text":"delegate","participant":{"actor_id":"alice","actor_type":"HUMAN","display_name":"Alice"}}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := storeDB.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil || claim.ID != childRun.ID {
		t.Fatalf("missing delegated run claim: %v", err)
	}
	const approvalID = "32ce2472-7817-4699-8f00-2fb7ee1ca9d6"
	_, err = storeDB.CommitRunStep(ctx, *claim, store.RunStep{Status: store.RunWaitingApproval, Checkpoint: json.RawMessage(`{"interaction":{"kind":"hitl_required","interaction_id":"` + approvalID + `","call_id":"call","tool_name":"external","allowed_decisions":["REJECT"]}}`)})
	if err != nil {
		t.Fatal(err)
	}
	childPath := agentAPIPrefix + "/sessions/" + child.ID
	var childInfo sessionInfo
	if err := json.Unmarshal([]byte(req("GET", childPath, "", alice, 200)), &childInfo); err != nil || childInfo.AppID != "shop" || childInfo.ExternalSessionKey != "" || childInfo.Parent != parent.ID {
		t.Fatal("incorrect delegated session binding")
	}
	childURL := agentAPIPrefix + "/runs/" + childRun.ID
	req("GET", childURL, "", alice, 200)
	const decision = `{"interaction_id":"` + approvalID + `","call_id":"call","decision":"REJECT"}`
	req("POST", childURL+"/hitl", decision, bob, 403)
	req("POST", childURL+"/hitl", decision, alice, 200)

	// Both credentials can enter the root room, but this task was delegated
	// by Alice. Bob cannot hydrate or edit its private canvas via the gateway.
	actor := api.Participant{ActorID: "alice", ActorType: "HUMAN"}
	id := newUUID()
	_, err = storeDB.WriteCanvas(api.WithInitiatingParticipant(ctx, actor), owner, child.ID,
		canvas.Actor{Type: canvas.User, ID: actor.ActorID, AgentID: child.AgentID, AgentVersion: child.AgentVersion},
		canvas.Edit{Action: "create", CanvasID: id, OperationID: "create", Title: "Draft", Kind: "markdown", Content: "draft"})
	if err != nil {
		t.Fatal(err)
	}
	path := agentAPIPrefix + "/canvases/" + id + "?session_id=" + child.ID
	req("GET", path, "", bob, 403)
	req("PUT", path, `{"content":"unrelated","expected_revision":1}`, bob, 403)
	tag := alice.Clone()
	tag.Set("If-Match", `"1"`)
	req("PUT", path, `{"content":"edited","expected_revision":2}`, tag, 400)
	req("PUT", path, `{"content":"edited","expected_revision":0}`, tag, 400)
	req("PUT", path, `{"content":"edited"}`, tag, 200)
	if got := req("GET", agentAPIPrefix+"/canvases/"+id+"/revisions?session_id="+child.ID+"&before=1", "", alice, 200); !strings.Contains(got, `"revisions":[]`) {
		t.Fatal("empty history was not an array", got)
	}
}

func TestTenantAppPostgresRevisionRotation(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	c := TenantAppConfig{ID: "shop", Name: "Shop", APIKeyEnv: "KEY", Allowed: []string{"dot-default"}, Daily: 123456, DataRegion: "sg"}
	env := map[string]string{"KEY": newUUID()}
	s := &service{db: db, roles: Roles{Harness: true}, config: Config{Storage: StorageConfig{Driver: "postgres"}}}
	provision := func(c TenantAppConfig) error {
		s.config.TenantApps = []TenantAppConfig{c}
		return s.initTenantApps(ctx, func(k string) string { return env[k] })
	}
	if err := provision(c); err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "app.shop", UserID: "test-region-owner"}
	if _, _, err := store.NewPostgres(db).EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	var cell string
	tenant := sha256.Sum256([]byte(owner.TenantID))
	if err := db.QueryRowContext(ctx, "SELECT data_region FROM users WHERE tenant_id=$1 AND subject=$2", tenant[:], owner.UserID).Scan(&cell); err != nil || cell != "sg" {
		t.Fatalf("regional app provisioning: %q %v", cell, err)
	}
	moved := c
	moved.DataRegion = "ae"
	moved.Revision = 2
	if err := provision(moved); err == nil {
		t.Fatal("changed region of a live tenant app")
	}
	digest := sha256.Sum256([]byte(env["KEY"]))
	check := func(q appLookup, want bool) {
		t.Helper()
		v, e := s.localAppPolicy(ctx, q)
		if want && (e != nil || v.ID != "shop" || v.Daily != 123456 || !slices.Equal(v.Allowed, c.Allowed)) || !want && !errors.Is(e, api.ErrForbidden) {
			t.Fatalf("policy lookup returned id %q,error %v", v.ID, e)
		}
	}
	check(appLookup{Digest: digest[:]}, true)
	original := env["KEY"]
	env["KEY"] = newUUID()
	if err := provision(c); err == nil {
		t.Fatal("changed same-revision key accepted")
	}
	c.Revision = 2
	if err := provision(c); err != nil {
		t.Fatal(err)
	}
	check(appLookup{Digest: digest[:]}, false)
	newer := sha256.Sum256([]byte(env["KEY"]))
	check(appLookup{Digest: newer[:]}, true)
	env["KEY"] = original
	c.Revision = 1
	if err := provision(c); err != nil {
		t.Fatal(err)
	}
	check(appLookup{Digest: newer[:]}, true)
	c.Revision = 3
	c.Status = "DISABLED"
	if err := provision(c); err != nil {
		t.Fatal(err)
	}
	check(appLookup{ID: "shop"}, false)
}

func TestTenantAppPostgresEncryptedWebhook(t *testing.T) {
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
	c := TenantAppConfig{ID: "shop", Name: "Shop", APIKeyEnv: "KEY", Allowed: []string{"dot-default"}, WebhookURL: "https://receiver.example/events", SigningEnv: "SIGNING"}
	env := map[string]string{"KEY": newUUID(), "SIGNING": newUUID()}
	s := &service{db: db, roles: Roles{Harness: true}, config: Config{Storage: StorageConfig{Driver: "postgres"}, TenantApps: []TenantAppConfig{c}}}
	provision := func() error { return s.initTenantApps(ctx, func(k string) string { return env[k] }) }
	t.Setenv("LAMP_ENVELOPE_KEYS", "")
	if err := provision(); err == nil {
		t.Fatal("configured webhook accepted without KEK")
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	for range 2 {
		if err := provision(); err != nil {
			t.Fatal(err)
		}
	}
	var stored []byte
	if err := db.QueryRowContext(ctx, "SELECT webhook_signing_secret FROM tenant_apps WHERE id='shop'").Scan(&stored); err != nil || strings.Contains(string(stored), env["SIGNING"]) || !strings.Contains(string(stored), `"key_id":"fixture"`) {
		t.Fatal("webhook signing material not encrypted", err)
	}
	if url, key, ok, err := s.outboxDestination(ctx, c.ID); err != nil || !ok || url != c.WebhookURL || string(key) != env["SIGNING"] {
		t.Fatal("delivery could not resolve secret", err)
	}
	env["SIGNING"] = newUUID()
	if err := provision(); err == nil {
		t.Fatal("same-revision webhook secret changed")
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", "")
	if _, key, ok, err := s.outboxDestination(ctx, c.ID); err == nil || ok || key != nil {
		t.Fatal("missing KEK released credential")
	}
}

func TestTenantAppPostgresStreamRevocation(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var offset atomic.Int64
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time {
		return start.Add(time.Since(start) + time.Duration(offset.Load()))
	})
	if err != nil {
		t.Fatal(err)
	}
	repo := store.NewMemory()
	cfg := Config{Storage: StorageConfig{Driver: "postgres"}, TenantApps: []TenantAppConfig{
		{ID: "shop", Name: "Shop", APIKeyEnv: "KEY", Allowed: []string{"dot-default"}},
	}}
	s := &service{db: db, roles: Roles{Gateway: true, Harness: true}, repo: repo, runs: repo, config: cfg, access: &access{userAuthority: keys[identity.Gateway]}}
	raw := newUUID()
	if err := s.initTenantApps(t.Context(), func(string) string { return raw }); err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "app.shop", UserID: "account"}
	msg := store.ExternalMessage{Owner: owner, AppID: "shop", AgentID: "dot-default", ExternalSessionKey: "room", ExternalMessageID: "initial", UpsertSession: true, Text: "hi", Participant: api.Participant{ActorID: "alice", DisplayName: "Alice", ActorType: "HUMAN"}}
	rec, err := repo.Ingress(t.Context(), msg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s.handler(func() bool { return true }))
	defer srv.Close()
	open := func(ttl time.Duration) (*http.Response, *bufio.Reader) {
		t.Helper()
		offset.Store(int64(ttl - identity.AppServiceTTL))
		token, err := keys[identity.Gateway].MintAppService("shop", "account", "alice", "HUMAN")
		offset.Store(0)
		if err != nil {
			t.Fatal(err)
		}
		r, err := http.NewRequestWithContext(t.Context(), "GET", srv.URL+agentAPIPrefix+"/sessions/"+rec.SessionID+"/stream", nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+token)
		res, err := (&http.Client{Timeout: 10 * time.Second}).Do(r)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != 200 {
			res.Body.Close()
			t.Fatalf("open %d", res.StatusCode)
		}
		reader := bufio.NewReader(res.Body)
		if line, err := reader.ReadString('\n'); err != nil || line != ": connected\n" {
			res.Body.Close()
			t.Fatal("stream did not open")
		}
		return res, reader
	}
	res, stream := open(2 * time.Second)
	_, err = io.Copy(io.Discard, stream)
	res.Body.Close()
	if err != nil {
		t.Fatalf("expired JWT did not close stream: %v", err)
	}
	res, stream = open(identity.AppServiceTTL)
	defer res.Body.Close()
	if _, err := db.ExecContext(t.Context(), "UPDATE tenant_apps SET status='DISABLED' WHERE id='shop'"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CancelTurn(t.Context(), owner, rec.RunID, false); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(stream)
	if err != nil || strings.Contains(string(data), "CANCELED") {
		t.Fatalf("stream continued after app disable: %v", err)
	}
}
