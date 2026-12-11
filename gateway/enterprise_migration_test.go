package gateway

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

func TestEnterpriseMigrationRoundTripAndErasure(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgresThrough(t, dsn, 28))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	apply := func(direction string) {
		t.Helper()
		name := filepath.Join("..", "deploy", "postgres", "migrations", "0029_enterprise_iam_oauth_and_channels."+direction+".sql")
		body, err := os.ReadFile(name)
		check(err)
		check(pgpool.ApplyMigration(ctx, db, body))
	}
	schema := func(want int) {
		t.Helper()
		var got int
		check(db.QueryRowContext(ctx, `SELECT version FROM lamp_schema_version WHERE id=1`).Scan(&got))
		if got != want {
			t.Fatalf("schema version %d, want %d", got, want)
		}
		err := lifecycle.CheckSchema(ctx, db, "postgres")
		if want == lifecycle.PostgreSQLVersion && err != nil || want != lifecycle.PostgreSQLVersion && !errors.Is(err, lifecycle.ErrSchemaMismatch) {
			t.Fatalf("startup schema check for v%d: %v", want, err)
		}
	}
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, query, args...)
		check(err)
	}
	expect := func(query string, args ...any) {
		t.Helper()
		var ok bool
		check(db.QueryRowContext(ctx, query, args...).Scan(&ok))
		if !ok {
			t.Fatalf("failed SQL assertion: %s", query)
		}
	}
	reject := func(query string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, query, args...)
		var state interface{ SQLState() string }
		if !errors.As(err, &state) || state.SQLState() != "23514" {
			t.Fatalf("expected check violation for %s, got %v", query, err)
		}
	}

	owner := api.Scope{TenantID: "enterprise-fixture", UserID: "erasure-target"}
	const createUser = `INSERT INTO users (tenant_id,subject) VALUES (sha256(convert_to($1,'UTF8')),$2) RETURNING id`
	var userID, peerID string
	schema(28)
	check(db.QueryRowContext(ctx, createUser, owner.TenantID, owner.UserID).Scan(&userID))
	check(db.QueryRowContext(ctx, createUser, owner.TenantID, "peer").Scan(&peerID))
	apply("up")
	schema(29)
	exec(`INSERT INTO organizations (id,name) VALUES ('temporary','temporary')`)
	apply("down")
	schema(28)
	expect(`SELECT count(*)=0 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname=current_schema() AND c.relname IN ('organizations','org_memberships','oidc_identities','user_oauth_connections')`)
	apply("up")
	schema(29)
	expect(`SELECT NOT EXISTS(SELECT FROM organizations)`)
	expect(`SELECT count(*)=2 FROM users WHERE id IN ($1,$2)`, userID, peerID)

	const membership = `INSERT INTO org_memberships (org_id,user_id,role) VALUES ('workspace',$1,$2)`
	const identity = `INSERT INTO oidc_identities (provider_id,issuer,subject,user_id) VALUES ('fixture','https://issuer.example',$1,$2)`
	const connection = `INSERT INTO user_oauth_connections (user_id,provider,encrypted_access_token,encrypted_refresh_token,key_version)
VALUES ($1,$2,$3,$4,'test')`
	exec(`INSERT INTO organizations (id,name) VALUES ('workspace','Workspace')`)
	exec(membership, userID, "member")
	exec(membership, peerID, "owner")
	exec(identity, "identifier", userID)
	keys, err := envelope.NewLocal("test", map[string][]byte{"test": make([]byte, 32)})
	check(err)
	aad := envelope.Context("test", owner.TenantID, owner.UserID, "github")
	access, err := envelope.Seal(ctx, keys, aad, []byte("fixture access token"))
	check(err)
	refresh, err := envelope.Seal(ctx, keys, aad, []byte("fixture refresh token"))
	check(err)
	reject(connection, userID, "github", []byte("plaintext"), nil)
	reject(connection, userID, "github", access, []byte("plaintext"))
	exec(connection, userID, "github", access, refresh)
	exec(connection, userID, "linear", access, nil)
	reject(`UPDATE user_oauth_connections SET status='REVOKED' WHERE user_id=$1 AND provider='linear'`, userID)
	exec(`UPDATE user_oauth_connections SET status='REVOKED', encrypted_access_token=''::bytea
WHERE user_id=$1 AND provider='linear'`, userID)

	tx, err := db.BeginTx(ctx, nil)
	check(err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO erasure_jobs (owner_hash,tenant_id,subject,step,claim_until)
VALUES (sha256(sha256(convert_to($1,'UTF8')) || convert_to($2,'UTF8')),$1,$2,3,clock_timestamp()+interval '5 minutes')`, owner.TenantID, owner.UserID)
	check(err)
	check(compliance.FenceSQL(ctx, tx, owner))
	check(tx.Commit())

	reject(membership, userID, "admin")
	reject(identity, "another-identifier", userID)
	reject(connection, userID, "slack", access, refresh)
	reject(`UPDATE org_memberships SET role='admin' WHERE user_id=$1`, userID)
	reject(`UPDATE oidc_identities SET email='new@example.test' WHERE user_id=$1`, userID)
	reject(`UPDATE user_oauth_connections SET expires_at=clock_timestamp() WHERE user_id=$1 AND provider='github'`, userID)

	tx, err = db.BeginTx(ctx, nil)
	check(err)
	defer tx.Rollback()
	check(compliance.PurgeSQL(ctx, tx, owner))
	_, err = tx.ExecContext(ctx, `UPDATE erasure_jobs SET step=4,tenant_id=NULL,subject=NULL WHERE tenant_id=$1 AND subject=$2`, owner.TenantID, owner.UserID)
	check(err)
	check(tx.Commit())
	expect(`SELECT NOT EXISTS (SELECT FROM users WHERE id=$1)
AND NOT EXISTS (SELECT FROM org_memberships WHERE user_id=$1)
AND NOT EXISTS (SELECT FROM oidc_identities WHERE user_id=$1)
AND NOT EXISTS (SELECT FROM user_oauth_connections WHERE user_id=$1)
AND EXISTS (SELECT FROM org_memberships WHERE org_id='workspace' AND user_id=$2 AND role='owner')`, userID, peerID)
	reject(createUser, owner.TenantID, owner.UserID)
}
