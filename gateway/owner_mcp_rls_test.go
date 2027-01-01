package gateway

import (
	"database/sql"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/compliance"
	extstore "github.com/lamp-agent/lampos/pkg/plugin/extension/store"
)

// The disposable runner provisions a normal schema owner. Never assume a
// general integration-test DSN is suitable for a forced row security check.
func TestOwnerMCPRowSecurity(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("LAMP_TEST_OWNER_MCP_RLS_DSN")
	if dsn == "" {
		t.Skip("run python3 deploy/tests/owner_mcp_rls.py")
	}
	scoped := agentFixturePostgres(t, dsn)
	open := func() *sql.DB {
		db, err := sql.Open("postgres", scoped)
		if err != nil {
			t.Fatal("open isolated MCP fixture")
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	var pid int
	var privileged bool
	if err := db.QueryRowContext(ctx, `SELECT pg_backend_pid(),rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb FROM pg_roles WHERE rolname=current_user`).Scan(&pid, &privileged); err != nil || privileged {
		t.Fatal("expected an ordinary, non-bypass role", err)
	}
	policy := func(name string, wantFailure bool) {
		t.Helper()
		src, err := os.ReadFile(filepath.Join("..", "deploy", "postgres", "rls", "owner_mcp_"+name+".sql"))
		if err != nil {
			t.Fatal(err)
		}
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_, err = conn.ExecContext(ctx, string(src))
		if err != nil {
			if _, rollbackErr := conn.ExecContext(ctx, "ROLLBACK"); rollbackErr != nil {
				t.Fatal(rollbackErr)
			}
		}
		if (err != nil) != wantFailure {
			t.Fatalf("policy %s unexpected result: %v", name, err)
		}
	}
	h := mcpHubTestHandler(&service{db: db, repo: store.NewPostgres(db), agents: registry.NewPostgres(db)})
	hub := extstore.NewPostgres(db)
	check := func(token string, want ...string) {
		t.Helper()
		if ids := mcpHubInstalled(t, h, token); !slices.Equal(ids, want) {
			t.Fatalf("unexpected catalog size %d", len(ids))
		}
	}
	unscoped := func() {
		t.Helper()
		var ok bool
		if err := db.QueryRowContext(ctx, `SELECT pg_backend_pid()=$1 AND nullif(current_setting('lamp.mcp_owner_id',true),'') IS NULL
   AND NOT EXISTS(SELECT FROM owner_mcp_servers)`, pid).Scan(&ok); err != nil || !ok {
			t.Fatal("unexpected pool change or residual scope", err)
		}
	}
	// Install before activation to cover pre-existing rows and a normal upgrade.
	mcpHubRequest(t, h, "alice-token", "github", "", http.StatusOK)
	check("alice-token", "github")
	policy("verify", true)
	policy("enable", false)
	policy("verify", false)
	unscoped()
	mcpHubRequest(t, h, "bob-token", "notion", "", http.StatusOK)
	mcpHubRequest(t, h, "other-token", "github", "", http.StatusOK)
	mcpHubRequest(t, h, "alice-token", "github", `{"endpoint":"https://example.org/sensitive-fixture","agent_ids":["dot-default"]}`, http.StatusOK)
	check("alice-token", "github")
	check("bob-token", "notion")
	check("other-token", "github")
	records, err := hub.ListMCP(ctx, mcpHubTestOwner)
	if err != nil || len(records) != 1 || records[0].Endpoint != "https://example.org/sensitive-fixture" {
		t.Fatal("owner update was not visible", err)
	}
	// Repeating the same opt-in must retain its original generation.
	registration := records[0]
	registration.Generation = newUUID()
	generation := registration.Generation
	for range 2 {
		if err := hub.RegisterMCP(ctx, mcpHubTestOwner, registration); err != nil {
			t.Fatal(err)
		}
		registration.Generation = newUUID()
	}
	if got, err := hub.ListMCP(ctx, mcpHubTestOwner); err != nil || len(got) != 1 || got[0].Generation != generation {
		t.Fatal("idempotent registration changed generation", err)
	}
	unscoped()
	requestAPI(t, h, "DELETE", agentAPIPrefix+"/mcp/catalog/github/install", "other-token", "", "", http.StatusNoContent)
	check("other-token")
	check("alice-token", "github")
	mcpHubRequest(t, h, "other-token", "linear", "", http.StatusOK)
	if err := hub.RegisterMCP(ctx, mcpHubTestOwner, extstore.MCPRegistration{ServerID: "invalid name"}); err == nil {
		t.Fatal("invalid registration succeeded")
	}
	unscoped()
	uid := func(tenant, user string) string {
		t.Helper()
		var id string
		if err := db.QueryRowContext(ctx, `SELECT id FROM users WHERE tenant_id=sha256(convert_to($1,'UTF8')) AND subject=$2`, tenant, user).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	alice, bob, other := uid("tenant-a", "alice"), uid("tenant-a", "bob"), uid("tenant-b", "alice")
	mustExec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// A misconfigured service role must not silently bypass the policy.
	mustExec("ALTER TABLE owner_mcp_servers NO FORCE ROW LEVEL SECURITY")
	policy("verify", true)
	if _, err := hub.ListMCP(ctx, mcpHubTestOwner); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("owner bypass was accepted", err)
	}
	mustExec("ALTER TABLE owner_mcp_servers FORCE ROW LEVEL SECURITY")
	mustExec("CREATE POLICY extra_mcp_test ON owner_mcp_servers FOR ALL USING (true)")
	policy("disable", true)
	unscoped()
	checkMCPRowPolicies(t, db, alice, bob, other)
	mustExec("DROP POLICY extra_mcp_test ON owner_mcp_servers")
	policy("verify", false)
	unscoped()

	// Keep a previously scoped transaction open on one physical connection.
	// A second connection admits erasure. The next statement must lose the row.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT set_config('lamp.mcp_owner_id',$1,true)", alice); err != nil {
		t.Fatal(err)
	}
	visible := func(want int) {
		t.Helper()
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM owner_mcp_servers").Scan(&count); err != nil || count != want {
			t.Fatal("unexpected registration count", count, err)
		}
	}
	visible(1)
	job, err := compliance.Request(ctx, open(), mcpHubTestOwner)
	if err != nil {
		t.Fatal(err)
	}
	visible(0)
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got, err := hub.ListMCP(ctx, mcpHubTestOwner); err != nil || len(got) != 0 {
		t.Fatal("erasing owner regained access", err)
	}
	if err = hub.RegisterMCP(ctx, mcpHubTestOwner, extstore.MCPRegistration{ServerID: "fetch"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("erasing owner registered", err)
	}
	unscoped()
	// Exercise the real SQL plane with a fixture claim, without constructing
	// a completion receipt or running the independent remote erasure planes.
	purge, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer purge.Rollback()
	if _, err = purge.ExecContext(ctx, `UPDATE erasure_jobs SET step=3,claim_until=clock_timestamp()+interval '2 minutes' WHERE id=$1`, job.JobID); err != nil {
		t.Fatal(err)
	}
	if err = compliance.PurgeSQL(ctx, purge, mcpHubTestOwner); err != nil {
		t.Fatal(err)
	}
	if err = purge.Commit(); err != nil {
		t.Fatal(err)
	}
	unscoped()
	check("other-token", "linear")
	check("bob-token", "notion")
	policy("disable", false)
	var cleaned bool
	if err := db.QueryRowContext(ctx, `SELECT count(*)=2 AND count(*) FILTER(WHERE user_id=$1)=0 FROM owner_mcp_servers`, alice).Scan(&cleaned); err != nil || !cleaned {
		t.Fatal("registration rows were only hidden, or foreign rows were removed", err)
	}
	check("other-token", "linear")
}

func checkMCPRowPolicies(t *testing.T, db *sql.DB, owner string, foreign ...string) {
	t.Helper()
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	deny := func(query, id string) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, "SAVEPOINT rejected"); err != nil {
			t.Fatal(err)
		}
		_, err := tx.ExecContext(ctx, query, id)
		var state interface{ SQLState() string }
		if !errors.As(err, &state) || state.SQLState() != "42501" {
			t.Fatalf("expected row security denial, got %v", err)
		}
		if _, err := tx.ExecContext(ctx, "ROLLBACK TO rejected"); err != nil {
			t.Fatal(err)
		}
	}
	const insert = `INSERT INTO owner_mcp_servers(user_id,server_id,endpoint,agent_ids) VALUES($1,'fetch','','[]')`
	deny(insert, owner)
	if _, err = tx.ExecContext(ctx, "SELECT set_config('lamp.mcp_owner_id',$1,true)", owner); err != nil {
		t.Fatal(err)
	}
	var own bool
	if err = tx.QueryRowContext(ctx, "SELECT count(*)=1 AND bool_and(user_id=$1) FROM owner_mcp_servers", owner).Scan(&own); err != nil || !own {
		t.Fatal("wrong unfiltered owner rows", err)
	}
	for _, id := range foreign {
		deny(insert, id)
		deny("UPDATE owner_mcp_servers SET user_id=$1", id)
		for _, query := range []string{"UPDATE owner_mcp_servers SET endpoint='' WHERE user_id=$1", "DELETE FROM owner_mcp_servers WHERE user_id=$1"} {
			res, err := tx.ExecContext(ctx, query, id)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 0 {
				t.Fatal("foreign write reached an owner row", err)
			}
		}
	}
}
