package lifecycle

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lib/pq"
)

func TestPostgresMultiAgentLegacyUpgradeAndSafeDowngrade(t *testing.T) {
	dbs, _ := emptyPostgresReplicas(t)
	db, ctx := dbs.db, t.Context()
	migrateVersions(t, db, 0, 4)
	var user, dot, primary, task, event, fact string
	rowID := func(out *string, query string, args ...any) {
		t.Helper()
		if err := db.QueryRowContext(ctx, query, args...).Scan(out); err != nil {
			t.Fatal(err)
		}
	}
	rowID(&user, `INSERT INTO users(tenant_id,subject) VALUES(decode(repeat('4a',32),'hex'),'legacy-user') RETURNING id`)
	rowID(&dot, "INSERT INTO dots(user_id) VALUES($1) RETURNING id", user)
	rowID(&primary, "INSERT INTO sessions(dot_id,kind) VALUES($1,'PRIMARY_DOT') RETURNING id", dot)
	rowID(&event, `INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content)
          VALUES(gen_random_uuid(),$1,1,'TEXT','user','legacy prompt') RETURNING id`, primary)
	rowID(&task, `INSERT INTO sessions(dot_id,kind,parent_session_id,spawned_from_event_id)
          VALUES($1,'TASK_SUBSESSION',$2,$3) RETURNING id`, dot, primary, event)
	rowID(&fact, `INSERT INTO memories(id,dot_id,content) VALUES(gen_random_uuid(),$1,'legacy fact') RETURNING id`, dot)
	migrateVersions(t, db, 4, 5)
	var valid bool
	if err := db.QueryRowContext(ctx, `SELECT s.agent_id='dot-default' AND v.version=1
        AND s.parent_session_id=$2 AND s.spawned_from_event_id=$3 AND b.primary_session_id=$2
        AND b.enabled AND m.scope='USER_GLOBAL' AND m.agent_id IS NULL
        FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN user_agent_bindings b ON b.user_id=d.user_id
        AND b.agent_id=s.agent_id JOIN agent_versions v ON v.agent_id=s.agent_id JOIN memories m ON m.dot_id=d.id WHERE s.id=$1 AND m.id=$4`, task, primary, event, fact).Scan(&valid); err != nil || !valid {
		t.Fatal("legacy backfill", valid, err)
	}
	expectReject := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err == nil {
			t.Fatal("accepted invalid write", q)
		}
	}
	expectReject("INSERT INTO agent_versions SELECT * FROM agent_versions WHERE agent_id='dot-default'")
	expectReject("INSERT INTO sessions(dot_id,kind) VALUES($1,'TASK_SUBSESSION')", dot)
	expectReject("UPDATE sessions SET agent_id='unregistered' WHERE id=$1", task)
	expectReject("UPDATE user_agent_bindings SET primary_session_id=$1 WHERE user_id=$2", task, user)
	expectReject("UPDATE memories SET scope='AGENT_SCOPED' WHERE id=$1", fact)
	if _, err := db.ExecContext(ctx, "UPDATE user_agent_bindings SET custom_persona_override='keep me' WHERE user_id=$1", user); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile(filepath.Join("..", "..", "deploy", "postgres", "migrations", "0005_multi_agent_platform.down.sql"))
	if err != nil {
		t.Fatal(err)
	}
	failedMigration(t, ctx, db, string(down))
	var persona string
	rowID(&persona, "SELECT custom_persona_override FROM user_agent_bindings WHERE user_id=$1", user)
	if persona != "keep me" {
		t.Fatal("partial downgrade")
	}
	if _, err := db.ExecContext(ctx, "UPDATE user_agent_bindings SET custom_persona_override='' WHERE user_id=$1", user); err != nil {
		t.Fatal(err)
	}
	migrateVersions(t, db, 5, 4)
	if err := db.QueryRowContext(ctx, `SELECT s.spawned_from_event_id=$2 AND s.parent_session_id=$3 AND m.content='legacy fact'
        FROM sessions s JOIN memories m ON s.dot_id=m.dot_id WHERE s.id=$1 AND m.id=$4`, task, event, primary, fact).Scan(&valid); err != nil || !valid {
		t.Fatal("restored schema lost legacy data", valid, err)
	}
	expectReject("INSERT INTO sessions(dot_id,kind) VALUES($1,'PRIMARY_DOT')", dot)
}
func failedMigration(t *testing.T, ctx context.Context, db *sql.DB, script string) *pq.Error {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, script); err == nil {
		t.Fatal("unsafe downgrade succeeded")
	}
	var refusal *pq.Error
	if !errors.As(err, &refusal) {
		t.Fatal("expected PostgreSQL downgrade refusal", err)
	}
	if _, err = conn.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	return refusal
}
