package gateway

import (
	"testing"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

// A live 0043 client must still be able to read and change existing
// schedules, including through prepared statements held across the DDL.
func TestUpgrade0043CalendarPreparation(t *testing.T) {
	p := newUpgradeProbe(t, 43)
	p.gate(43)
	ctx := t.Context()
	p.run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES(sha256('tenant'::bytea),'tenant'::bytea,'owner');
INSERT INTO dots(user_id) SELECT id FROM users;
INSERT INTO sessions(dot_id,agent_id,kind) SELECT id,'dot-default','PRIMARY_DOT' FROM dots;`)
	const cron = `INSERT INTO triggers(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,kind,instruction,
 creation_hash,cron,timezone,misfire_policy,max_catchup_seconds,snapshot)
 SELECT 'tenant','owner','owner','HUMAN',id,agent_id,'CRON','brief',
 sha256('brief'::bytea),'0 9 * * *','UTC','SKIP_MISSED',3600,`
	const gmail = `'{"kind":"gmail_unread_counts","connection_id":"11111111-1111-1111-1111-111111111111"}'`
	const calendar = `'{"kind":"google_calendar_next_24h","connection_id":"22222222-2222-2222-2222-222222222222"}'`
	const prep = `'{"kind":"google_calendar_prep","connection_id":"22222222-2222-2222-2222-222222222222","prep_connection_id":"33333333-3333-3333-3333-333333333333"}'`
	p.run(cron + gmail + " FROM sessions")
	p.rejectWrite(t, cron+prep+" FROM sessions", "23514")
	c, err := p.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	edit, err := c.PrepareContext(ctx, `UPDATE triggers SET instruction=$1,revision=revision+1,snapshot=snapshot
 WHERE snapshot->>'kind'='gmail_unread_counts' RETURNING instruction,revision,snapshot->>'connection_id'`)
	if err != nil {
		t.Fatal(err)
	}
	defer edit.Close()
	oldClient := func(label string, want int) {
		t.Helper()
		if err := lifecycle.CheckSchemaVersion(ctx, p.db, "postgres", 43); err != nil {
			t.Fatal(err)
		}
		var instruction, id string
		var revision int
		if err := edit.QueryRowContext(ctx, label).Scan(&instruction, &revision, &id); err != nil || instruction != label ||
			revision != want || id != "11111111-1111-1111-1111-111111111111" {
			t.Fatalf("0043 writer revision %d during %s: %v", revision, label, err)
		}
	}
	oldClient("before", 2)
	p.rejectPartial(t, "UPDATE lamp_schema_version SET version=44,min_binary_version=43 WHERE id=1")
	p.migrate(44, "up", "")
	p.migrate(44, "up", "migration 0044 requires schema version 43")
	oldClient("rolling", 3)
	p.run(cron + calendar + " FROM sessions")
	p.expect("SELECT count(*)=2 AND count(calendar_observation)=0 FROM triggers")
	for _, statement := range []string{
		"ALTER TABLE triggers RENAME COLUMN calendar_observation TO missing",
		"ALTER TABLE triggers ALTER COLUMN calendar_observation TYPE text",
		"ALTER TABLE triggers ALTER COLUMN calendar_observation SET DEFAULT '{}'::jsonb",
		"ALTER TABLE triggers DROP CONSTRAINT trigger_personal_snapshot",
		"ALTER TABLE triggers DROP CONSTRAINT trigger_personal_snapshot, ADD CONSTRAINT trigger_personal_snapshot CHECK (snapshot->>'kind' IN ('google_calendar_next_24h','gmail_unread_counts','google-calendar-prep') OR snapshot ? 'prep_connection_id') NOT VALID",
		"ALTER TABLE triggers DROP CONSTRAINT trigger_personal_snapshot, ADD CONSTRAINT trigger_personal_snapshot CHECK (snapshot IS NULL OR snapshot->>'kind' IN ('google_calendar_next_24h','gmail_unread_counts')) NOT VALID",
	} {
		p.rejectPartial(t, statement)
	}
	for _, invalid := range []string{
		prep + "::jsonb - 'prep_connection_id'",
		prep + `::jsonb || '{"prep_connection_id":"22222222-2222-2222-2222-222222222222"}'`,
		prep + `::jsonb || '{"extra":true}'`,
		gmail + `::jsonb || '{"prep_connection_id":"33333333-3333-3333-3333-333333333333"}'`,
	} {
		p.rejectWrite(t, cron+invalid+" FROM sessions", "23514")
	}

	p.migrate(44, "down", "cancel calendar preparation subscriptions", cron+prep+" FROM sessions")
	p.run(`UPDATE triggers SET status='CANCELED',next_fire_at=NULL,revision=revision+1,calendar_observation='{"revision":1}'
 WHERE snapshot->>'kind'='google_calendar_prep';
INSERT INTO proactive_inbox_items(tenant_id,user_id,item_id,source_run_id,agent_id,title,summary,status,action_kind,expires_at)
 VALUES ('tenant','owner','move','run','dot-default','Moved','Prep','PENDING_APPROVAL','calendar_prep',now()+interval '1 hour'),
        ('tenant','owner','legacy','run','dot-default','Review','Later','PENDING_APPROVAL','foreground_task',now()+interval '1 hour');
INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input)
 SELECT gen_random_uuid(),d.user_id,u.tenant_subject,d.id,s.id,'queued','QUEUED','{}'
 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id;`)
	p.migrate(44, "down", "finish calendar preparation runs", `INSERT INTO proactive_inbox_items
 (tenant_id,user_id,item_id,source_run_id,agent_id,title,summary,status,action_kind,approval_run_id)
 SELECT 'tenant','owner','approved','run','dot-default','Booked','Ready','APPROVED','calendar_prep',id::text FROM agent_runs`)
	p.run(`UPDATE agent_runs SET status='COMPLETED';
UPDATE proactive_inbox_items SET draft_payload='{"calendar":{"outcome":"VERIFIED"}}' WHERE item_id='approved';
INSERT INTO triggers(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,kind,instruction,creation_hash,coalesce_window_ms,max_batch_size)
 SELECT 'tenant','owner','owner','HUMAN',id,agent_id,'EVENT_STREAM','CI',sha256('CI'::bytea),200,1 FROM sessions;`)
	p.migrate(44, "down", "drain GitHub workflow alerts", `INSERT INTO trigger_event_buffer(trigger_id,external_event_id,payload,payload_hash)
 SELECT id,'github-ci-failure-v1-'||repeat('a',64),'{}',sha256('CI'::bytea) FROM triggers WHERE kind='EVENT_STREAM'`)
	p.expect("SELECT calendar_observation IS NOT NULL FROM triggers WHERE status='CANCELED'")
	p.expect("SELECT count(*)=2 FROM proactive_inbox_items WHERE status='PENDING_APPROVAL'")
	// An admitted batch remains incompatible until its worker has finished.
	p.run(`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input,origin)
 SELECT gen_random_uuid(),d.user_id,u.tenant_subject,d.id,s.id,'queued','QUEUED','{}','PROACTIVE_EVENT_BATCH'
 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id;
UPDATE trigger_event_buffer SET consumed_at=now(),payload=NULL,batch_size=1,
 run_id=(SELECT id FROM agent_runs WHERE origin='PROACTIVE_EVENT_BATCH')`)
	p.migrate(44, "down", "drain GitHub workflow alerts")
	p.run("UPDATE agent_runs SET status='COMPLETED' WHERE origin='PROACTIVE_EVENT_BATCH'")
	p.migrate(44, "down", "")
	p.expect(`SELECT min_binary_version=42 AND (SELECT column_default='42' FROM information_schema.columns
 WHERE table_schema=current_schema() AND table_name='lamp_schema_version' AND column_name='min_binary_version')
 FROM lamp_schema_version WHERE id=1`)
	oldClient("rollback", 4)
	p.expect(`SELECT (SELECT count(*)=1 FROM triggers WHERE status='CANCELED' AND snapshot IS NULL)
 AND (SELECT count(*)=2 FROM triggers WHERE status='ACTIVE' AND snapshot IS NOT NULL)
 AND (SELECT status='EXPIRED' AND decided_at IS NOT NULL FROM proactive_inbox_items WHERE item_id='move')
 AND (SELECT status='PENDING_APPROVAL' FROM proactive_inbox_items WHERE item_id='legacy')
 AND (SELECT status='APPROVED' AND draft_payload#>>'{calendar,outcome}'='VERIFIED'
      FROM proactive_inbox_items WHERE item_id='approved')`)
	p.rejectWrite(t, cron+prep+" FROM sessions", "23514")
	p.migrate(44, "up", "")
	oldClient("reapply", 5)
	p.expect("SELECT min_binary_version=43 FROM lamp_schema_version WHERE id=1")
}
