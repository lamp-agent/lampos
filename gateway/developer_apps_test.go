package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func TestDeveloperAppMemoryUnavailable(t *testing.T) {
	s := &service{roles: Roles{Gateway: true, Harness: true}, access: studioAccess()}
	h := s.handler(func() bool { return true })
	studioRequest(t, h, "GET", developerAppsPath, "owner", nil, 503)
	studioRequest(t, h, "GET", developerAppsPath, "", nil, 401)
}

func TestDeveloperAppPublicAPI(t *testing.T) {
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
	for _, o := range []api.Scope{studioOwner, studioOtherTenant, studioOtherUser} {
		if _, _, err := repo.EnsureDot(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	s := &service{roles: Roles{Harness: true}, db: db, repo: repo, runs: repo, workbenchHistory: repo, agents: registry.NewPostgres(db), runtimeAuthority: keys[identity.Runtime],
		config: Config{Storage: StorageConfig{Driver: "postgres"}, TenantApps: []TenantAppConfig{{ID: "shop", Name: "Shop", APIKeyEnv: "OPERATOR", Allowed: []string{api.DefaultAgentID}}}}}
	operator := newUUID()
	if err := s.initTenantApps(ctx, func(string) string { return operator }); err != nil {
		t.Fatal(err)
	}
	cfg := engine.Config{Store: repo, Durable: repo, Agents: s.agents, Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(), RunPollInterval: 15 * time.Millisecond, AuthorizeAppAgent: s.authorizeAppAgent,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		}}
	s.configureRunIdentity(&cfg)
	s.kernel, err = engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.kernel.Close()
	rt := httptest.NewServer(s.handler(func() bool { return true }))
	defer rt.Close()
	brain, err := newBrainClient(rt.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{roles: Roles{Gateway: true}, brain: brain, access: studioAccess()}
	edge.access.userAuthority = keys[identity.Gateway]
	h := edge.handler(func() bool { return true })

	const agent = "support-bot"
	studioRequest(t, h, "POST", agentAPIPrefix+"/agents", "owner", createAgent{ID: agent, Visibility: registry.Private, Archetype: registry.Companion, Version: registry.Version{SystemPrompt: "Private system instruction."}}, 201)
	key, newKey := newUUID(), newUUID()
	hash := func(k string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(k))) }
	request := func(method, path, auth, customer, tag string, input any, want int) *httptest.ResponseRecorder {
		t.Helper()
		var raw []byte
		if input != nil {
			var err error
			raw, err = json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
		}
		r := httptest.NewRequest(method, path, bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		if customer == "" {
			r.Header.Set("Authorization", "Bearer "+auth)
		} else {
			r.Header.Set("X-Lamp-App-Key", auth)
			r.Header.Set("X-Lamp-User-ID", customer)
		}
		if tag != "" {
			r.Header.Set("If-Match", tag)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		for _, secret := range []string{key, hash(key), newKey, hash(newKey), operator, hash(operator)} {
			if strings.Contains(w.Body.String(), secret) {
				t.Fatalf("%s %s exposed a credential", method, path)
			}
		}
		if want != w.Code {
			t.Fatalf("%s %s: expected %d, got %d %s", method, path, want, w.Code, w.Body)
		}
		return w
	}
	create := authn.DeveloperAppCreate{Name: "Help", AgentID: agent, KeyHash: hash(key), CanaryEnabled: true}
	for _, other := range []string{"other-tenant", "other-user"} {
		request("POST", developerAppsPath, other, "", "", create, 404)
	}
	request("POST", developerAppsPath, "owner", "", "", authn.DeveloperAppCreate{Name: "Help", AgentID: agent, KeyHash: hash(operator)}, 409)
	request("POST", developerAppsPath, "owner", "", "", authn.DeveloperAppCreate{Name: "Help", AgentID: agent, KeyHash: "invalid"}, 400)
	request("POST", developerAppsPath, "owner", "", "", map[string]string{"name": "Help", "agent_id": agent, "api_key_sha256": hash(key), "api_key": key}, 400)
	made := request("POST", developerAppsPath, "owner", "", "", create, 201)
	app := studioJSON[authn.DeveloperApp](t, made)
	if app.AgentID != agent || app.Revision != 1 || !app.CanaryEnabled || app.Status != "ACTIVE" || made.Header().Get("ETag") != `"1"` || !validAppID(app.ID) {
		t.Fatal("invalid creation receipt")
	}
	apps := func(token string) []authn.DeveloperApp {
		return studioJSON[authn.DeveloperAppReply](t, request("GET", developerAppsPath, token, "", "", nil, 200)).Apps
	}
	if len(apps("owner")) != 1 || len(apps("other-user")) != 0 || len(apps("other-tenant")) != 0 {
		t.Fatal("application listing escaped creator scope")
	}
	request("POST", developerAppsPath, "owner", "", "", authn.DeveloperAppCreate{Name: "Duplicate canary", AgentID: agent, KeyHash: hash(newKey), CanaryEnabled: true}, 409)
	path := developerAppsPath + "/" + app.ID
	rotate := map[string]string{"api_key_sha256": hash(newKey)}
	request("POST", path+"/rotate", "other-user", "", `"1"`, rotate, 404)
	request("DELETE", path, "other-tenant", "", `"1"`, nil, 404)
	request("POST", path+"/rotate", "owner", "", "", rotate, 428)
	request("DELETE", path, "owner", "", `"2"`, nil, 412)
	request("DELETE", developerAppsPath+"/shop", "owner", "", `"1"`, nil, 404)
	const customer = "customer-7"
	request("GET", developerAppsPath, key, customer, "", nil, 403)
	request("GET", agentAPIPrefix+"/agents/"+agent, key, customer, "", nil, 403)
	request("POST", agentAPIPrefix+"/agents/"+agent+"/versions", key, customer, "", nil, 403)
	request("POST", agentAPIPrefix+"/auth/token", key, customer, "", nil, 403)
	request("POST", agentAPIPrefix+"/auth/token", operator, customer, "", nil, 200)
	payload := map[string]any{"text": "Hello", "external_session_key": "customer-7:room-1", "external_message_id": "msg-1", "upsert_session": true}
	request("POST", agentAPIPrefix+"/agents/dot-default/messages", key, customer, "", payload, 403)
	send := agentAPIPrefix + "/agents/" + agent + "/messages"
	receipt := studioJSON[store.IngressReceipt](t, request("POST", send, key, customer, "", payload, 202))
	if receipt.RunID == "" || receipt.SessionID == "" {
		t.Fatal("missing session or run")
	}
	again := studioJSON[store.IngressReceipt](t, request("POST", send, key, customer, "", payload, 202))
	if !again.Duplicate || again.RunID != receipt.RunID || again.EventID != receipt.EventID {
		t.Fatal("duplicate turn scheduled")
	}
	session := agentAPIPrefix + "/sessions/" + receipt.SessionID
	run := agentAPIPrefix + "/runs/" + receipt.RunID
	wait := func(path string) {
		deadline := time.Now().Add(10 * time.Second)
		for {
			result := studioJSON[store.Run](t, request("GET", path, key, customer, "", nil, 200))
			if result.Status == store.RunCompleted {
				return
			}
			if time.Now().After(deadline) || result.Status != store.RunQueued && result.Status != store.RunRunning {
				t.Fatalf("wanted completed run, got %s (%s)", result.Status, result.LastError)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	wait(run)
	request("GET", session+"/events", key, "customer-8", "", nil, 404)
	request("GET", run, key, "customer-8", "", nil, 404)
	request("POST", send, key, "customer-8", "", payload, 404)
	history := request("GET", session+"/events", key, customer, "", nil, 200)
	if !strings.Contains(history.Body.String(), "Hello") || !strings.Contains(history.Body.String(), "assistant") || strings.Contains(history.Body.String(), "Private system instruction.") {
		t.Fatal("incomplete or overexposed history")
	}
	next := studioJSON[store.IngressReceipt](t, request("POST", session+"/messages", key, customer, "", map[string]string{"external_message_id": "msg-2", "text": "Continue"}, 202))
	if next.SessionID != receipt.SessionID || next.RunID == receipt.RunID {
		t.Fatal("invalid continuation")
	}
	wait(agentAPIPrefix + "/runs/" + next.RunID)
	business := api.Scope{TenantID: "app." + app.ID, UserID: customer}
	// A concurrent room holds compatible locks on this provisioned owner.
	// The public submission must reach 202 without re-running bootstrap.
	lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	hold, err := db.BeginTx(lockCtx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback()
	var ownerID string
	if err := hold.QueryRowContext(lockCtx, `SELECT u.id FROM users u
		JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id='dot-default'
		WHERE u.tenant_subject=$1 AND u.subject=$2 FOR SHARE OF u,b`, []byte(business.TenantID), customer).Scan(&ownerID); err != nil {
		t.Fatal(err)
	}
	warmRoom := map[string]any{"text": "Hello", "external_session_key": "customer-7:room-2", "external_message_id": "msg-1", "upsert_session": true}
	warm := studioJSON[store.IngressReceipt](t, request("POST", send, key, customer, "", warmRoom, 202))
	if err := hold.Commit(); err != nil {
		t.Fatalf("warm room waited for owner lock release: %v", err)
	}
	if warm.Duplicate || warm.SessionID == receipt.SessionID || warm.RunID == receipt.RunID || warm.RunID == "" {
		t.Fatal("warm room reused the first room's message")
	}
	wait(agentAPIPrefix + "/runs/" + warm.RunID)
	if _, err := s.agents.Get(ctx, business, agent, 0); !errors.Is(err, registry.ErrNotFound) {
		t.Fatal("business principal acquired catalog rights")
	}
	oldDigest := sha256.Sum256([]byte(key))
	if _, err := s.localAppPolicy(ctx, appLookup{Digest: oldDigest[:]}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("legacy protocol accepted restricted key")
	}
	rotated := request("POST", path+"/rotate", "owner", "", `"1"`, rotate, 200)
	if rotated.Header().Get("ETag") != `"2"` {
		t.Fatal("rotation did not advance revision")
	}
	request("GET", run, key, customer, "", nil, 401)
	request("GET", run, newKey, customer, "", nil, 200)
	request("POST", path+"/rotate", "owner", "", `"1"`, rotate, 412)
	request("POST", path+"/rotate", "owner", "", `"2"`, map[string]string{"api_key_sha256": hash(key)}, 409)
	request("GET", run, newKey, customer, "", nil, 200)
	request("DELETE", path, "owner", "", `"2"`, nil, 204)
	request("GET", run, newKey, customer, "", nil, 401)
	request("POST", path+"/rotate", "owner", "", `"3"`, rotate, 409)
	if _, err := s.agents.Resolve(ctx, business, agent, 0); !errors.Is(err, registry.ErrNotFound) {
		t.Fatal("execution rights survived revocation")
	}
	if a := apps("owner"); len(a) != 1 || a[0].Status != "DISABLED" || a[0].Revision != 3 {
		t.Fatal("revocation metadata missing")
	}
	if _, err := db.ExecContext(ctx, `UPDATE tenant_apps SET status='ACTIVE' WHERE id=$1`, app.ID); err == nil {
		t.Fatal("database revived retired binding")
	}
	request("POST", developerAppsPath, "owner", "", "", create, 409)
	// A fresh delegation to the same Agent has a different business tenant,
	// even when the external user, room and message identifiers are reused.
	separateKey := newUUID()
	second := studioJSON[authn.DeveloperApp](t, request("POST", developerAppsPath, "owner", "", "", authn.DeveloperAppCreate{Name: "Second", AgentID: agent, KeyHash: hash(separateKey)}, 201))
	if second.ID == app.ID || second.CanaryEnabled {
		t.Fatal("new app inherited prior delegation")
	}
	request("GET", run, separateKey, customer, "", nil, 404)
	independent := studioJSON[store.IngressReceipt](t, request("POST", send, separateKey, customer, "", payload, 202))
	if independent.SessionID == receipt.SessionID || independent.RunID == receipt.RunID || independent.Duplicate {
		t.Fatal("room identity escaped application boundary")
	}
	// Two independent callers use the same ETag. Only one key may win.
	rotatePath := developerAppsPath + "/" + second.ID + "/rotate"
	type attemptedRotation struct {
		key  string
		code int
	}
	results := make(chan attemptedRotation, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			candidate := newUUID()
			r := httptest.NewRequest("POST", rotatePath, strings.NewReader(fmt.Sprintf(`{"api_key_sha256":%q}`, hash(candidate))))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Authorization", "Bearer owner")
			r.Header.Set("If-Match", `"1"`)
			w := httptest.NewRecorder()
			<-start
			h.ServeHTTP(w, r)
			results <- attemptedRotation{candidate, w.Code}
		}()
	}
	close(start)
	winner, loser := <-results, <-results
	if winner.code != 200 {
		winner, loser = loser, winner
	}
	if winner.code != 200 || loser.code != 412 {
		t.Fatalf("concurrent rotations returned %d and %d", winner.code, loser.code)
	}
	independentRun := agentAPIPrefix + "/runs/" + independent.RunID
	request("GET", independentRun, separateKey, customer, "", nil, 401)
	request("GET", independentRun, loser.key, customer, "", nil, 401)
	request("GET", independentRun, winner.key, customer, "", nil, 200)
	// The FK uses this transition during creator erasure. Never discard the
	// consumer's historical sessions or reassign them to an operator app.
	if _, err := db.ExecContext(ctx, `UPDATE tenant_apps SET developer_user_id=NULL WHERE id=$1`, second.ID); err != nil {
		t.Fatal(err)
	}
	request("GET", independentRun, winner.key, customer, "", nil, 401)
	var cleaned bool
	if err := db.QueryRowContext(ctx, `SELECT status='DISABLED' AND name<>'Second' AND revision=3 AND EXISTS(SELECT FROM sessions WHERE id=$2 AND app_id=$1) FROM tenant_apps WHERE id=$1`, second.ID, independent.SessionID).Scan(&cleaned); err != nil || !cleaned {
		t.Fatalf("creator erasure did not retire delegation safely: %v", err)
	}
}
