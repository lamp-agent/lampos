package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func passwordlessFixture(t *testing.T, local bool) http.Handler {
	t.Helper()
	cfg := Config{Listen: "127.0.0.1:8080", Storage: StorageConfig{Driver: "memory"}, PasswordlessLocalFixture: local,
		PasswordlessBootstrap: []BootstrapGrant{{TenantID: "rack", UserID: "immutable-id", Handle: "alice", DeviceFingerprint: "trusted-device", TokenEnv: "TICKET"}}}
	roles := Roles{Gateway: true, Harness: true, Realtime: true}
	keys, err := newAccess(cfg, roles, func(env string) string {
		if env == "TICKET" {
			return strings.Repeat("a", 32)
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	authorities, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	keys.userAuthority = authorities[identity.Gateway]
	s := &service{config: cfg, roles: roles, access: keys, repo: store.NewMemory()}
	mux := http.NewServeMux()
	s.mountPhase4Auth(mux)
	return mux
}

func authRequest(h http.Handler, method, path, data, bearer string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "http://127.0.0.1"+path, strings.NewReader(data))
	r.RemoteAddr = "127.0.0.1:1234"
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestLocalPasswordlessBootstrapReturnsOnePrimary(t *testing.T) {
	h := passwordlessFixture(t, true)
	const count = 8
	var group sync.WaitGroup
	ids := make(chan string, count)
	for range count {
		group.Add(1)
		go func() {
			defer group.Done()
			w := authRequest(h, "POST", "/v1/auth/passwordless", `{"handle":"alice"}`, "")
			var pair tokenPair
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &pair) != nil || pair.Refresh == "" || pair.ExpiresIn != 900 {
				t.Errorf("login failed: %d", w.Code)
				return
			}
			w = authRequest(h, "GET", "/v1/me", "", pair.Access)
			var me struct {
				User struct {
					ID     string
					Tenant string `json:"tenant_id"`
				}
				Dot     struct{ ID string }
				Primary sessionInfo `json:"primary_session"`
			}
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &me) != nil || me.User.Tenant != fixtureTenant ||
				me.User.ID != "handle.alice" || me.Primary.Kind != "PRIMARY_DOT" || me.Primary.ID == "" || me.Primary.DotID != me.Dot.ID {
				t.Errorf("invalid identity or primary metadata: %d", w.Code)
				return
			}
			ids <- me.Primary.ID
		}()
	}
	group.Wait()
	close(ids)
	first := <-ids
	for id := range ids {
		if id != first {
			t.Fatal("concurrent bootstrap returned different primary sessions")
		}
	}
	r := httptest.NewRequest("POST", "http://localhost/v1/auth/passwordless", strings.NewReader(`{"handle":"alice"}`))
	r.RemoteAddr = "127.0.0.1:1234"
	r.Header.Set("X-Forwarded-For", "192.0.2.7")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Fatalf("external request reached local-only login: %d", w.Code)
	}
	r = httptest.NewRequest("POST", "http://127.0.0.1:8080/v1/auth/passwordless", strings.NewReader(`{"handle":"alice"}`))
	r.RemoteAddr = "127.0.0.1:1234"
	r.Header.Set("Origin", "http://localhost:3000")
	r.Header.Set("X-Forwarded-Host", "localhost:3000")
	r.Header.Set("X-Forwarded-For", "::ffff:127.0.0.1")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("local Next.js request failed: %d", w.Code)
	}
}

func TestRackTicketBindingAndSingleUseRefresh(t *testing.T) {
	h := passwordlessFixture(t, false)
	ticket := strings.Repeat("a", 32)
	for _, denied := range []string{`{"handle":"alice"}`, `{"handle":"bob","bootstrap_token":"` + ticket + `"}`, `{"device_fingerprint":"trusted-device"}`} {
		if w := authRequest(h, "POST", "/v1/auth/passwordless", denied, ""); w.Code != 401 {
			t.Fatalf("unbound sign-in: %d", w.Code)
		}
	}
	login := `{"device_fingerprint":"trusted-device","bootstrap_token":"` + ticket + `"}`
	w := authRequest(h, "POST", "/v1/auth/passwordless", login, "")
	var original tokenPair
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &original) != nil {
		t.Fatalf("ticket sign-in failed: %d", w.Code)
	}
	if w = authRequest(h, "POST", "/v1/auth/passwordless", login, ""); w.Code != 401 {
		t.Fatalf("spent ticket accepted: %d", w.Code)
	}
	data := `{"refresh_token":"` + original.Refresh + `"}`
	responses := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() { responses <- authRequest(h, "POST", "/v1/auth/refresh", data, "") }()
	}
	var rotated tokenPair
	success := 0
	for range 2 {
		w = <-responses
		if w.Code == 401 {
			continue
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &rotated) != nil || rotated.Refresh == original.Refresh {
			t.Fatalf("invalid refresh result: %d", w.Code)
		}
		success++
	}
	if success != 1 {
		t.Fatalf("concurrent rotation had %d winners", success)
	}
	w = authRequest(h, "GET", "/v1/me", "", rotated.Access)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"id":"immutable-id"`) {
		t.Fatal("rotated token lost rack identity")
	}
	if w = authRequest(h, "GET", "/v1/me", "", original.Refresh); w.Code != 401 {
		t.Fatal("accepted refresh token as a bearer access token")
	}
}

func TestPostgresAuthAcrossReplicas(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	authorities, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "test-auth-" + newUUID(), UserID: newUUID()}
	ticket := newUUID()
	hash := sha256.Sum256([]byte(ticket))
	cfg := Config{Storage: StorageConfig{Driver: "postgres"}}
	var edges [2]http.Handler
	var dbs [2]*sql.DB
	for i := range edges {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		dbs[i] = db
		runtime := &service{config: cfg, db: db, repo: store.NewPostgres(db), roles: Roles{Harness: true}, runtimeAuthority: authorities[identity.Runtime]}
		internal := http.NewServeMux()
		runtime.mountBrain(internal)
		server := httptest.NewServer(internal)
		defer server.Close()
		brain, err := newBrainClient(server.URL, "", authorities[identity.Gateway])
		if err != nil {
			t.Fatal(err)
		}
		defer brain.client.CloseIdleConnections()
		edge := &service{config: cfg, roles: Roles{Gateway: true}, brain: brain, access: &access{
			userAuthority: authorities[identity.Gateway],
			bootstrapKeys: []bootstrapCredential{{owner: owner, digest: hash, handle: "rack-user", dataRegion: "sg"}},
		}}
		mux := http.NewServeMux()
		edge.mountPhase4Auth(mux)
		edges[i] = mux
	}
	defer func() {
		if _, err := dbs[0].ExecContext(ctx, "DELETE FROM auth_refresh_grants WHERE tenant_subject=$1 AND user_subject=$2", owner.TenantID, owner.UserID); err != nil {
			t.Error(err)
		}
		if _, err := dbs[0].ExecContext(ctx, "DELETE FROM auth_spent_bootstrap WHERE digest=$1", hash[:]); err != nil {
			t.Error(err)
		}
	}()

	path := "/v1/auth/passwordless"
	input := `{"handle":"rack-user","bootstrap_token":"` + ticket + `"}`
	var winner tokenPair
	for range 2 {
		responses := make(chan *httptest.ResponseRecorder, len(edges))
		for _, edge := range edges {
			go func() { responses <- authRequest(edge, "POST", path, input, "") }()
		}
		winner = tokenPair{}
		for range edges {
			w := <-responses
			if w.Code == 401 {
				continue
			}
			if w.Code != 200 || winner.Refresh != "" || json.Unmarshal(w.Body.Bytes(), &winner) != nil {
				t.Fatalf("unexpected replica outcome: %d", w.Code)
			}
		}
		if winner.Refresh == "" {
			t.Fatal("no successful replica")
		}
		var cell string
		tenant := sha256.Sum256([]byte(owner.TenantID))
		if err := dbs[0].QueryRowContext(ctx, "SELECT data_region FROM users WHERE tenant_id=$1 AND subject=$2", tenant[:], owner.UserID).Scan(&cell); err != nil || cell != "sg" {
			t.Fatalf("lost region through signed runtime exchange: %q %v", cell, err)
		}
		path, input = "/v1/auth/refresh", `{"refresh_token":"`+winner.Refresh+`"}`
	}
	var primary string
	for _, edge := range edges {
		w := authRequest(edge, "GET", "/v1/me", "", winner.Access)
		var me struct {
			Primary sessionInfo `json:"primary_session"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &me) != nil || me.Primary.ID == "" ||
			(primary != "" && primary != me.Primary.ID) || me.Primary.Kind != "PRIMARY_DOT" {
			t.Fatal("replicas disagreed on primary session", w.Code)
		}
		primary = me.Primary.ID
	}
	if _, err := dbs[0].ExecContext(ctx, "UPDATE auth_refresh_grants SET expires_at=now() WHERE digest=decode($1,'hex')", credentialDigest(winner.Refresh)); err != nil {
		t.Fatal(err)
	}
	if w := authRequest(edges[1], "POST", path, input, ""); w.Code != 401 {
		t.Fatalf("expired refresh status: %d", w.Code)
	}
}

type failingBootstrap struct {
	store.Repository
	err error
}

func (r failingBootstrap) EnsureDot(ctx context.Context, owner api.Scope) (harness.Dot, harness.Session, error) {
	return harness.Dot{}, harness.Session{}, r.err
}

func TestMemoryBootstrapFailureLeavesTicketUsable(t *testing.T) {
	ctx := context.Background()
	auth := newAuthMemory()
	owner := api.Scope{TenantID: "org", UserID: "alice"}
	q := authChange{Action: "login", Owner: owner, TicketDigest: credentialDigest("a"), NextDigest: credentialDigest("b")}
	unavailable := errors.New("storage unavailable")
	if _, err := auth.change(ctx, q, time.Now(), failingBootstrap{err: unavailable}); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	if len(auth.spent) != 0 || len(auth.grants) != 0 {
		t.Fatal("failed provisioning changed credentials")
	}
	if got, err := auth.change(ctx, q, time.Now(), store.NewMemory()); err != nil || got != owner {
		t.Fatal(got, err)
	}
}

func TestPostgresBootstrapRollsBackOnCredentialFailure(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	owner := api.Scope{TenantID: "test-auth-" + newUUID(), UserID: newUUID()}
	holder := api.Scope{TenantID: "test-auth-" + newUUID(), UserID: newUUID()}
	q := authChange{Action: "login", Owner: owner, TicketDigest: credentialDigest(newUUID()), NextDigest: credentialDigest(newUUID())}
	// The final insert will conflict, after the ticket and identity have both been written in the transaction.
	if _, err := db.ExecContext(ctx, `INSERT INTO auth_refresh_grants(digest,tenant_subject,user_subject,expires_at)
		VALUES(decode($1,'hex'),$2,$3,now()+interval '1 hour')`, q.NextDigest, holder.TenantID, holder.UserID); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := db.ExecContext(ctx, "DELETE FROM auth_refresh_grants WHERE (tenant_subject=$1 AND user_subject=$2) OR (tenant_subject=$3 AND user_subject=$4)", owner.TenantID, owner.UserID, holder.TenantID, holder.UserID); err != nil {
			t.Error(err)
		}
		if _, err := db.ExecContext(ctx, "DELETE FROM auth_spent_bootstrap WHERE digest=decode($1,'hex')", q.TicketDigest); err != nil {
			t.Error(err)
		}
	}()
	s := &service{config: Config{Storage: StorageConfig{Driver: "postgres"}}, db: db, repo: store.NewPostgres(db)}
	if _, err = s.applyAuth(ctx, q); err == nil {
		t.Fatal("expected final credential insert to fail")
	}
	tenant := sha256.Sum256([]byte(owner.TenantID))
	var user, spent bool
	if err = db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE tenant_id=$1 AND subject=$2),
		EXISTS(SELECT 1 FROM auth_spent_bootstrap WHERE digest=decode($3,'hex'))`, tenant[:], owner.UserID, q.TicketDigest).Scan(&user, &spent); err != nil {
		t.Fatal(err)
	}
	if user || spent {
		t.Fatalf("partial login committed: user=%v spent_ticket=%v", user, spent)
	}
	q.NextDigest = credentialDigest(newUUID())
	if got, err := s.applyAuth(ctx, q); err != nil || got != owner {
		t.Fatalf("retry: owner=%v err=%v", got, err)
	}
	var primaries int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM users u JOIN dots d ON d.user_id=u.id JOIN sessions s ON s.dot_id=d.id
		WHERE u.tenant_id=$1 AND u.subject=$2 AND s.kind='PRIMARY_DOT'`, tenant[:], owner.UserID).Scan(&primaries); err != nil || primaries != 1 {
		t.Fatalf("retry primaries=%d err=%v", primaries, err)
	}
}
