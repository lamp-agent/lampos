package gateway

import "testing"

func TestUpgrade0042BusinessCanaryDrain(t *testing.T) {
	p := newUpgradeProbe(t, 42)
	p.gate(42)
	p.rejectPartial(t, "UPDATE lamp_schema_version SET version=43 WHERE id=1")
	p.migrate(43, "up", "")
	p.migrate(43, "up", "migration 0043 requires schema version 42")
	for _, statement := range []string{
		"ALTER TABLE evolution_campaigns RENAME COLUMN enrollment_closed_at TO missing",
		"ALTER TABLE agent_runs RENAME COLUMN canary_baseline_epoch TO missing",
		"ALTER TABLE agent_runs DROP CONSTRAINT canary_baseline_claim",
		"DROP INDEX evolution_closed_winner",
		"ALTER TABLE sessions DISABLE TRIGGER pin_session_drain",
		"ALTER TABLE agent_runs DISABLE TRIGGER route_draining_turn",
		"ALTER TABLE evolution_canary_enrollments DISABLE TRIGGER guard_closed_enrollment",
		"ALTER TABLE evolution_briefing_reviews DISABLE TRIGGER guard_closed_briefing",
		"ALTER TABLE evolution_campaigns DISABLE TRIGGER guard_drain_deadline",
		"DROP FUNCTION lamp_business_pin(uuid,text,text,integer,boolean)",
		"DROP FUNCTION lamp_trial_deadline(timestamptz,timestamptz,integer)",
	} {
		p.rejectPartial(t, statement)
	}

	p.run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES(sha256('tenant'::bytea),'tenant'::bytea,'owner');
INSERT INTO dots(user_id) SELECT id FROM users;
INSERT INTO sessions(dot_id,agent_id,kind) SELECT id,'dot-default','PRIMARY_DOT' FROM dots;`)
	p.migrate(43, "down", "finish or roll back the draining business canary first",
		`INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy,enrollment_closed_at)
SELECT id,'tenant','dot-default',1,'drain','CANARY_ACTIVE','{}',now()-interval '25 hours' FROM users`)
	p.rejectWrite(t, "UPDATE evolution_campaigns SET status='PROMOTED'", "40001")
	p.run("UPDATE evolution_campaigns SET status='ROLLED_BACK'")
	p.migrate(43, "down", "finish displaced baseline turns first",
		`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input,canary_baseline_epoch)
SELECT gen_random_uuid(),d.user_id,u.tenant_subject,d.id,s.id,'queued','WAITING_APPROVAL','{}',0
FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id`)
	p.run("UPDATE agent_runs SET status='CANCELED'")
	p.migrate(43, "down", "")
	p.expect("SELECT min_binary_version=41 FROM lamp_schema_version WHERE id=1")
	p.expect(`SELECT (SELECT count(*)=1 FROM agent_runs WHERE status='CANCELED')
 AND (SELECT count(*)=1 FROM evolution_campaigns WHERE status='ROLLED_BACK')
 AND to_regprocedure(format('%I.lamp_business_pin(uuid,text,text,integer,boolean)',current_schema())) IS NULL`)
	p.migrate(43, "up", "")
	p.expect("SELECT min_binary_version=42 FROM lamp_schema_version WHERE id=1")
}
