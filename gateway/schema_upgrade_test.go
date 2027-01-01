package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness/tools/vault"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

// upgradeProbe always uses a private schema, even when CI has already
// initialized public at the latest release.
type upgradeProbe struct {
	db      *sql.DB
	run     func(string)
	expect  func(string)
	gate    func(int)
	migrate func(int, string, string, ...string)
}

func newUpgradeProbe(t *testing.T, start int) upgradeProbe {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", agentFixturePostgresThrough(t, dsn, start))
	if err != nil {
		t.Fatal("open migration fixture")
	}
	t.Cleanup(func() { _ = db.Close() })
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	run := func(query string) {
		t.Helper()
		_, err := db.ExecContext(ctx, query)
		check(err)
	}
	expect := func(query string) {
		t.Helper()
		var ok bool
		check(db.QueryRowContext(ctx, query).Scan(&ok))
		if !ok {
			t.Fatalf("unexpected migration state: %s", query)
		}
	}
	gate := func(version int) {
		t.Helper()
		var observed int
		check(db.QueryRowContext(ctx, `SELECT version FROM lamp_schema_version WHERE id=1`).Scan(&observed))
		if observed != version {
			t.Fatalf("schema %d, expected %d", observed, version)
		}
		err := lifecycle.CheckSchema(ctx, db, "postgres")
		if version == lifecycle.PostgreSQLVersion {
			check(err)
		} else if !errors.Is(err, lifecycle.ErrSchemaMismatch) {
			t.Fatalf("startup should reject v%d, got %v", version, err)
		}
	}
	migrate := func(version int, direction, refusal string, pendingWrite ...string) {
		t.Helper()
		matches, err := filepath.Glob(filepath.Join("..", "deploy", "postgres", "migrations", fmt.Sprintf("%04d_*.%s.sql", version, direction)))
		check(err)
		if len(matches) != 1 {
			t.Fatalf("expected a unique %04d %s migration", version, direction)
		}
		body, err := os.ReadFile(matches[0])
		check(err)
		var before int
		if refusal != "" {
			check(db.QueryRowContext(ctx, "SELECT version FROM lamp_schema_version WHERE id=1").Scan(&before))
		}
		if len(pendingWrite) != 0 {
			err = downgradeBehindWriter(t, db, body, pendingWrite[0])
		} else {
			err = pgpool.ApplyMigration(ctx, db, body)
		}
		if refusal != "" {
			if err == nil || !strings.Contains(err.Error(), refusal) {
				t.Fatalf("expected %q, got %v", refusal, err)
			}
			gate(before)
			return
		}
		check(err)
		if direction == "down" {
			version--
		}
		gate(version)
	}

	return upgradeProbe{db: db, run: run, expect: expect, gate: gate, migrate: migrate}
}

// Keep the corrupted schema private to this transaction. This also verifies
// that a matching object in public cannot substitute for a missing local one.
func (p upgradeProbe) rejectPartial(t *testing.T, statement string, args ...any) {
	t.Helper()
	tx, err := p.db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(t.Context(), statement, args...); err != nil {
		t.Fatal(err)
	}
	// Probe the release claiming this schema, not just today's binary,
	// which would reject most historical fixtures solely on their age.
	var binary int
	if err := tx.QueryRowContext(t.Context(), "SELECT version FROM lamp_schema_version WHERE id=1").Scan(&binary); err != nil {
		t.Fatal(err)
	}
	if err := lifecycle.CheckSchemaVersion(t.Context(), tx, "postgres", binary); !errors.Is(err, lifecycle.ErrSchemaMismatch) {
		t.Fatalf("accepted incomplete schema after %s: %v", statement, err)
	}
}

func (p upgradeProbe) rejectWrite(t *testing.T, query, state string) {
	t.Helper()
	_, err := p.db.ExecContext(t.Context(), query)
	var driverErr interface{ SQLState() string }
	if !errors.As(err, &driverErr) || driverErr.SQLState() != state {
		t.Fatalf("expected SQLSTATE %s after %s, got %v", state, query, err)
	}
}

// TestUpgrade0030To0034 runs the actual migration files and service startup
// gate. The seeded approval models a v0 checkpoint without account bindings.
func TestUpgrade0030To0034(t *testing.T) {
	p := newUpgradeProbe(t, 30)
	db, ctx := p.db, t.Context()
	run, expect, gate, migrate := p.run, p.expect, p.gate, p.migrate
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	gate(30)
	p.rejectPartial(t, "UPDATE lamp_schema_version SET version=$1 WHERE id=1", lifecycle.PostgreSQLVersion)
	for version := 31; version <= 34; version++ {
		migrate(version, "up", "")
	}
	for version := 34; version >= 31; version-- {
		migrate(version, "down", "")
	}
	t.Log("empty up/down and release-gated startup passed")

	run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES(sha256('tenant'::bytea),'tenant'::bytea,'owner');
INSERT INTO dots(user_id) SELECT id FROM users WHERE subject='owner';
INSERT INTO sessions(dot_id,agent_id,kind) SELECT id,'dot-default','PRIMARY_DOT' FROM dots;
INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input,checkpoint)
SELECT gen_random_uuid(),d.user_id,u.tenant_subject,d.id,s.id,'queued','WAITING_APPROVAL','{}','{"phase":"MODEL_TURN_SAVED"}'
FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id;
INSERT INTO memories(id,dot_id,content,superseded_at) SELECT gen_random_uuid(),id,'retired',now() FROM dots;
INSERT INTO owner_mcp_servers(user_id,server_id,endpoint,agent_ids)
SELECT id,'portal','https://portal.example/mcp','["dot-default"]' FROM users;
INSERT INTO user_oauth_connections(user_id,provider,account_label,encrypted_access_token,key_version)
SELECT id,'google','work',('lamp:v1:'||repeat('x',128))::bytea,'fixture' FROM users;
INSERT INTO triggers(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,kind,instruction,creation_hash,cron,timezone,misfire_policy,max_catchup_seconds)
SELECT 'tenant','owner','owner','HUMAN',id,agent_id,'CRON','brief',sha256('brief'::bytea),'0 9 * * *','UTC','SKIP_MISSED',3600 FROM sessions;`)

	for version := 31; version <= 34; version++ {
		migrate(version, "up", "")
	}
	expect(`SELECT (SELECT count(*)=1 FROM memories WHERE forgotten_at=superseded_at)
AND (SELECT count(*)=1 FROM users WHERE memory_forget_gen=1)
AND (SELECT count(*)=1 FROM owner_mcp_servers WHERE generation IS NULL)
AND (SELECT count(*)=1 FROM user_oauth_connections WHERE provider='google' AND account_label='work' AND mcp_binding IS NULL)
AND (SELECT count(*)=1 FROM triggers WHERE snapshot IS NULL AND status='ACTIVE')`)
	var checkpoint []byte
	check(db.QueryRowContext(ctx, `SELECT checkpoint FROM agent_runs WHERE status='WAITING_APPROVAL'`).Scan(&checkpoint))
	if err := connectors.CheckRunGrant(ctx, db, vault.Request{Provider: "google"}, checkpoint); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("legacy approval should be refused, got %v", err)
	}
	run(`UPDATE owner_mcp_servers SET generation=gen_random_uuid();
UPDATE owner_mcp_servers SET endpoint='https://changed.example/mcp';`)
	expect(`SELECT generation IS NULL FROM owner_mcp_servers`)
	t.Log("v30 memory backfill, dormant MCP preferences, unchanged SaaS grants and rejected legacy approval passed")

	migrate(34, "down", "detach or cancel scheduled snapshots",
		`UPDATE triggers SET snapshot=jsonb_build_object('kind','gmail_unread_counts','connection_id',
 (SELECT id::text FROM user_oauth_connections WHERE provider='google'));`)
	expect(`SELECT snapshot IS NOT NULL FROM triggers`)
	// Deliberately change only synthetic rows in this isolated SQL fixture.
	// Operators cancel subscriptions and revoke connections through the API.
	run(`UPDATE triggers SET status='CANCELED'`)
	migrate(34, "down", "")
	migrate(33, "down", "revoke active MCP grants",
		`INSERT INTO user_oauth_connections(user_id,provider,mcp_binding,encrypted_access_token,key_version)
SELECT id,'mcp.portal',repeat('a',64),('lamp:v1:'||repeat('x',128))::bytea,'fixture' FROM users;`)
	expect(`SELECT count(*)=1 FROM user_oauth_connections WHERE mcp_binding IS NOT NULL AND status='ACTIVE'`)
	run(`UPDATE user_oauth_connections SET status='REVOKED', encrypted_access_token=''::bytea WHERE mcp_binding IS NOT NULL`)
	migrate(33, "down", "")
	expect(`SELECT count(*)=1 AND bool_and(provider='google') FROM user_oauth_connections`)
	migrate(32, "down", "remove active MCP installations",
		`UPDATE owner_mcp_servers SET generation=gen_random_uuid()`)
	expect(`SELECT generation IS NOT NULL FROM owner_mcp_servers`)
	run(`DELETE FROM owner_mcp_servers WHERE server_id='portal'`)
	migrate(32, "down", "")
	run(`INSERT INTO memories(id,dot_id,content) SELECT gen_random_uuid(),id,'recent' FROM dots`)
	migrate(31, "down", "would expose forgotten evidence",
		`UPDATE memories SET superseded_at=now(), forgotten_at=now() WHERE content='recent'`)
	expect(`SELECT count(*)=2 AND bool_and(forgotten_at IS NOT NULL) FROM memories`)
	for version := 32; version <= lifecycle.PostgreSQLVersion; version++ {
		migrate(version, "up", "")
	}
	expect(`SELECT count(*)=2 AND bool_and(forgotten_at IS NOT NULL) FROM memories`)
	t.Log("concurrent snapshot, OAuth, MCP activation, forget guards and forward recovery passed")
}

// TestUpgrade0034ToCurrent exercises the last deployed schema with an active
// snapshot, unchanged tenant app, pending approval and personal canary. The
// replay never sends a request to an external service.
func TestUpgrade0034ToCurrent(t *testing.T) {
	const base = 34
	p := newUpgradeProbe(t, base)
	p.gate(base)
	p.run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES(sha256('tenant'::bytea),'tenant'::bytea,'owner');
INSERT INTO dots(user_id) SELECT id FROM users;
INSERT INTO sessions(dot_id,agent_id,kind) SELECT id,'dot-default','PRIMARY_DOT' FROM dots;
INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
VALUES('existing','Existing',sha256('fixture'::bytea),'["dot-default"]','ACTIVE');
INSERT INTO user_oauth_connections(user_id,provider,account_label,encrypted_access_token,key_version)
SELECT id,'google','work',('lamp:v1:'||repeat('x',128))::bytea,'fixture' FROM users;
INSERT INTO triggers(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,kind,instruction,creation_hash,cron,timezone,misfire_policy,max_catchup_seconds)
SELECT 'tenant','owner','owner','HUMAN',id,agent_id,'CRON','brief',sha256('brief'::bytea),'0 9 * * *','UTC','SKIP_MISSED',3600 FROM sessions;
INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input,checkpoint)
SELECT gen_random_uuid(),d.user_id,u.tenant_subject,d.id,s.id,'queued','WAITING_APPROVAL','{}','{"checkpoint_version":1}'
FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id;
INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
SELECT id,'tenant','dot-default',1,'existing','CANARY_ACTIVE','{}' FROM users;
INSERT INTO evolution_canary_enrollments(run_id,campaign_id,agent_version)
SELECT r.id,c.id,1 FROM agent_runs r CROSS JOIN evolution_campaigns c;`)

	// The Scheduler's own 0034-only rollback fixture is skipped on later heads.
	// Exercise both the constraint and the snapshot-free round trip here.
	if _, err := p.db.ExecContext(t.Context(), `UPDATE triggers SET snapshot='{}'`); err == nil {
		t.Fatal("0034 accepted an incomplete personal snapshot")
	}
	p.migrate(base, "down", "")
	p.migrate(base, "up", "")
	p.expect(`SELECT snapshot IS NULL AND status='ACTIVE' AND instruction='brief' FROM triggers`)
	p.run(`UPDATE triggers SET snapshot=jsonb_build_object('kind','gmail_unread_counts','connection_id',
 (SELECT id::text FROM user_oauth_connections WHERE provider='google'))`)
	preserve := func() {
		t.Helper()
		p.expect(`SELECT (SELECT count(*)=1 FROM tenant_apps WHERE id='existing' AND status='ACTIVE' AND revision=1)
AND (SELECT count(*)=1 FROM triggers t JOIN user_oauth_connections c ON t.snapshot->>'connection_id'=c.id::text
       WHERE t.snapshot->>'kind'='gmail_unread_counts' AND t.status='ACTIVE' AND c.account_label='work')
AND (SELECT count(*)=1 FROM agent_runs r JOIN evolution_canary_enrollments e ON e.run_id=r.id
       JOIN evolution_campaigns c ON e.campaign_id=c.id
       WHERE r.status='WAITING_APPROVAL' AND r.checkpoint='{"checkpoint_version":1}' AND c.status='CANARY_ACTIVE')`)
	}
	preserve()
	for pass := 0; pass < 2; pass++ {
		for version := base + 1; version <= lifecycle.PostgreSQLVersion; version++ {
			// Even if an operator accidentally advanced just the version row, a
			// pending migration must still prevent admission of the new binary.
			p.rejectPartial(t, "UPDATE lamp_schema_version SET version=$1 WHERE id=1", lifecycle.PostgreSQLVersion)
			p.migrate(version, "up", "")
			preserve()
		}
		if pass == 0 {
			for version := lifecycle.PostgreSQLVersion; version > base; version-- {
				p.migrate(version, "down", "")
				preserve()
			}
		}
	}
	p.expect(`SELECT NOT developer_managed AND NOT developer_canary_enabled
 AND developer_user_id IS NULL AND developer_agent_id IS NULL FROM tenant_apps WHERE id='existing'`)
	p.expect(`SELECT c.suite_version IS NULL AND c.business_app_id IS NULL
 AND c.business_feedback_count=0 AND e.business_app_id IS NULL
 FROM evolution_campaigns c JOIN evolution_canary_enrollments e ON e.campaign_id=c.id`)
	for _, statement := range []string{
		"ALTER TABLE tenant_apps RENAME COLUMN developer_managed TO missing",
		"ALTER INDEX tenant_apps_developer_canary RENAME TO missing",
		"ALTER FUNCTION lamp_business_canary_authorized(text,text,uuid) RENAME TO missing",
		"ALTER FUNCTION lamp_canary_suite_eligible(uuid,text,integer) RENAME TO missing",
		"ALTER FUNCTION lamp_suite_inputs_distinct(jsonb) RENAME TO missing",
		"ALTER TABLE evolution_agent_suites RENAME COLUMN canary_eligible TO missing",
		"ALTER TABLE evolution_agent_suites DISABLE TRIGGER immutable_agent_suites",
		"ALTER TABLE evolution_campaigns DISABLE TRIGGER pin_campaign_suite",
		"ALTER TABLE evolution_campaigns RENAME COLUMN business_feedback_count TO missing",
		"ALTER TABLE evolution_canary_enrollments DISABLE TRIGGER guard_enrollment_audience",
		"ALTER TABLE evolution_canary_enrollments RENAME COLUMN business_app_id TO missing",
		"ALTER TABLE agent_eval_jobs RENAME COLUMN lease_epoch TO missing",
	} {
		p.rejectPartial(t, statement)
	}
	p.gate(lifecycle.PostgreSQLVersion)
	t.Logf("populated 0034 -> %04d -> 0034 -> %04d passed", lifecycle.PostgreSQLVersion, lifecycle.PostgreSQLVersion)
}

func TestReleaseMigrationRollbackGuards(t *testing.T) {
	p := newUpgradeProbe(t, 34)
	p.run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES(sha256('tenant'::bytea),'tenant'::bytea,'owner');
INSERT INTO agent_definitions(id,owner_user_id,visibility,archetype)
SELECT 'fixture',id,'PRIVATE','COMPANION' FROM users;
INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,
    tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
VALUES ('fixture',1,'fixture','{}','{}','{}','[]','NONE','NONE','[]');`)

	p.migrate(35, "up", "")
	p.migrate(35, "down", "decommission developer apps",
		`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,developer_user_id,developer_agent_id)
SELECT 'managed','Managed',sha256('managed'::bytea),'["fixture"]','ACTIVE',true,id,'fixture' FROM users;`)
	p.expect(`SELECT lamp_business_agent_authorized('managed','fixture',id)
 AND NOT lamp_business_canary_authorized('managed','fixture',id) FROM users`)

	p.migrate(36, "up", "")
	p.migrate(36, "down", "rollback would lose owner evaluation suites",
		`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
SELECT id,'fixture',1,'suite-1',repeat('a',64),2,
 '[{"id":"a","prompt":"What is 2 plus 2?","answer":"4"},{"id":"b","prompt":"Name a primary color.","answer":"red"}]'
 FROM users;`)
	p.expect(`SELECT count(*)=1 FROM evolution_agent_suites WHERE version=1 AND case_count=2
 AND canary_eligible AND lamp_canary_suite_eligible(user_id,agent_id,version)`)
	// Include referencing tables so the refusal must come from the suite
	// immutability trigger, not PostgreSQL's foreign-key check.
	if _, err := p.db.ExecContext(t.Context(), `TRUNCATE evolution_agent_suites CASCADE`); err == nil ||
		!strings.Contains(err.Error(), "agent suite versions are immutable") {
		t.Fatalf("expected a refusal to truncate creator suites, got %v", err)
	}

	p.migrate(37, "up", "")
	_, err := p.db.ExecContext(t.Context(), `UPDATE tenant_apps SET developer_canary_enabled=true WHERE id='managed'`)
	if err == nil || !strings.Contains(err.Error(), "immutable developer application binding") {
		t.Fatalf("expected a refusal of an in-place business canary grant, got %v", err)
	}
	p.run(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,developer_user_id,developer_agent_id,developer_canary_enabled)
SELECT 'managed-canary','Managed Canary',sha256('managed-canary'::bytea),'["fixture"]','ACTIVE',true,id,'fixture',true FROM users;`)
	p.migrate(37, "down", "rollback would discard business campaign attribution",
		`INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy,business_feedback_count)
SELECT id,'tenant','fixture',1,'campaign','QUEUED','{}',3 FROM users;`)
	p.expect(`SELECT suite_version=1 AND business_app_id='managed-canary' AND business_feedback_count=3 FROM evolution_campaigns`)

	p.migrate(38, "up", "")
	p.migrate(38, "down", "finish or cancel active evaluations",
		`INSERT INTO agent_eval_jobs(user_id,tenant_subject,agent_id,agent_version,suite_version,suite_sha256,operation_id,total)
SELECT id,tenant_subject,'fixture',1,1,repeat('a',64),'job-1',2 FROM users;`)
	p.expect(`SELECT count(*)=1 FROM agent_eval_jobs WHERE status='QUEUED' AND lease_epoch=0`)
}

// Wait for a real PostgreSQL lock conflict before allowing the late writer
// to commit. A reader that runs the guard before locking will see stale data.
func downgradeBehindWriter(t *testing.T, db *sql.DB, body []byte, write string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	writer, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, write); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = pgpool.ApplyMigration(ctx, db, body)
	}()
	defer func() { cancel(); <-done }()
	for {
		var blocked bool
		if err := writer.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT FROM pg_locks WHERE locktype='relation' AND NOT granted
 AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case <-done:
			t.Fatalf("rollback guard ran before the pending write committed: %v", result)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	<-done
	return result
}
