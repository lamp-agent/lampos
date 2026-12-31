package gateway

import (
	"testing"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func TestUpgrade0044EvolutionHistory(t *testing.T) {
	p := newUpgradeProbe(t, 44)
	ctx := t.Context()
	p.gate(44)
	p.run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES(sha256('tenant'::bytea),'tenant'::bytea,'owner');
INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
SELECT id,'tenant','dot-default',1,'existing','REJECTED','{}' FROM users;`)
	writer, err := p.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	stmt, err := writer.PrepareContext(ctx, `UPDATE evolution_campaigns SET reason=$1,updated_at=clock_timestamp()
 WHERE operation_id='existing' RETURNING reason,status,baseline_version`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	oldWriter := func(step string) {
		t.Helper()
		if err := lifecycle.CheckSchemaVersion(ctx, p.db, "postgres", 44); err != nil {
			t.Fatal(err)
		}
		var reason, status string
		var version int
		if err := stmt.QueryRowContext(ctx, step).Scan(&reason, &status, &version); err != nil ||
			reason != step || status != "REJECTED" || version != 1 {
			t.Fatalf("0044 writer at %s: %v", step, err)
		}
	}
	oldWriter("before")
	p.rejectPartial(t, "UPDATE lamp_schema_version SET version=45,min_binary_version=44 WHERE id=1")
	const create = "CREATE INDEX evolution_creator_history ON evolution_campaigns "
	const drop = "DROP INDEX evolution_creator_history"
	const exact = "(user_id,agent_id,created_at DESC,id DESC)"
	p.run(create + "(user_id,agent_id,created_at DESC,id)")
	p.migrate(45, "up", "invalid or unexpected evolution_creator_history")
	p.expect("SELECT version=44 AND min_binary_version=43 FROM lamp_schema_version")
	p.run(drop)
	// Simulate a lost connection after CREATE INDEX but before updating the
	// watermark. The retry must adopt this index without rebuilding it.
	p.run(create + exact)
	var before, after int64
	indexOID := func(dst *int64) {
		t.Helper()
		if err := p.db.QueryRowContext(ctx, "SELECT 'evolution_creator_history'::regclass::oid").Scan(dst); err != nil {
			t.Fatal(err)
		}
	}
	indexOID(&before)
	p.migrate(45, "up", "")
	indexOID(&after)
	if before != after {
		t.Fatal("recreated a completed history index on retry")
	}
	p.migrate(45, "up", "migration 0045 requires schema version 44")
	oldWriter("mixed")
	p.expect("SELECT version=45 AND min_binary_version=44 FROM lamp_schema_version")
	for _, ddl := range []string{
		drop,
		drop + "; " + create + "(agent_id,user_id,created_at DESC,id DESC)",
		drop + "; " + create + "(user_id,agent_id,created_at DESC,id)",
		drop + "; " + create + exact + " WHERE status='PROMOTED'",
		drop + "; CREATE UNIQUE INDEX evolution_creator_history ON evolution_campaigns " + exact,
	} {
		p.rejectPartial(t, ddl)
	}
	p.migrate(45, "down", "")
	p.expect("SELECT to_regclass(format('%I.evolution_creator_history',current_schema())) IS NULL")
	oldWriter("rollback")
	p.migrate(45, "up", "")
	p.expect("SELECT reason='rollback' AND operation_id='existing' FROM evolution_campaigns")
}
