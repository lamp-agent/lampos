package gateway

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func newBriefingUpgradeProbe(t *testing.T) upgradeProbe {
	t.Helper()
	p := newUpgradeProbe(t, 39)
	p.gate(39)
	p.run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES
  (sha256('tenant'::bytea),'tenant'::bytea,'owner'),
  (sha256('app.shop'::bytea),'app.shop'::bytea,'customer');
INSERT INTO agent_definitions(id,owner_user_id,visibility,archetype)
SELECT 'briefing',id,'PRIVATE','TASK_SPECIALIST' FROM users WHERE subject='owner';
INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,
    tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
VALUES ('briefing',1,'brief','{}','{}','{}','[]','NONE','NONE','[]');
INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,
    developer_user_id,developer_agent_id,developer_canary_enabled)
SELECT 'shop','Shop',sha256('shop'::bytea),'["briefing"]','ACTIVE',true,id,'briefing',true
 FROM users WHERE subject='owner';
INSERT INTO dots(user_id) SELECT id FROM users WHERE subject='customer';
INSERT INTO sessions(dot_id,agent_id,kind,app_id,external_session_key,topology)
SELECT id,'briefing','TASK_SUBSESSION','shop','inbox','DIRECT' FROM dots;
INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,origin,input,agent_version)
SELECT gen_random_uuid(),d.user_id,u.tenant_subject,d.id,s.id,'immediate','COMPLETED','PROACTIVE_EVENT_BATCH',
 '{"analysis_only":true}',1 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id;
INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
SELECT id,'briefing',1,'events',repeat('a',64),2,
 '[{"id":"a","prompt":"Check","event_payload":"{\"state\":1}","answer":"alert"},
   {"id":"b","prompt":"Check","event_payload":"{\"state\":2}","answer":"","expect_suppressed":true}]'
 FROM users WHERE subject='owner';`)
	return p
}

func (p upgradeProbe) rejectBriefingWrite(t *testing.T, query, state string) {
	t.Helper()
	_, err := p.db.ExecContext(t.Context(), query)
	var driverErr interface{ SQLState() string }
	if !errors.As(err, &driverErr) || driverErr.SQLState() != state {
		t.Fatalf("expected SQLSTATE %s after %s, got %v", state, query, err)
	}
}

func TestUpgrade0039BriefingReviews(t *testing.T) {
	p := newBriefingUpgradeProbe(t)
	p.rejectPartial(t, "UPDATE lamp_schema_version SET version=$1 WHERE id=1", lifecycle.PostgreSQLVersion)
	p.migrate(40, "up", "")
	p.expect(`SELECT count(*)=0 FROM evolution_briefing_reviews`)
	p.migrate(41, "up", "")
	for _, stmt := range []string{
		"ALTER TABLE evolution_briefing_reviews RENAME COLUMN expected_decision TO missing",
		"ALTER INDEX evolution_briefing_pending_errors RENAME TO missing",
		"ALTER INDEX evolution_briefing_campaign RENAME TO missing",
		"ALTER TABLE evolution_briefing_reviews DROP CONSTRAINT evolution_briefing_reviews_pkey",
		"ALTER TABLE evolution_briefing_reviews DROP CONSTRAINT evolution_briefing_reviews_run_id_fkey",
		"ALTER TABLE evolution_briefing_reviews DROP CONSTRAINT evolution_briefing_reviews_campaign_id_fkey, ADD FOREIGN KEY (campaign_id) REFERENCES evolution_campaigns(id)",
	} {
		p.rejectPartial(t, stmt)
	}
	p.migrate(41, "down", "")

	// A late admission pins the event suite even after a text-only publication.
	const busy = "finish business event campaigns before rollback"
	p.migrate(40, "down", busy, `INSERT INTO evolution_campaigns(
 user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
SELECT id,'tenant','briefing',1,'event-trial','QUEUED','{}' FROM users WHERE subject='owner'`)
	p.expect(`SELECT suite_version=1 AND business_app_id='shop' FROM evolution_campaigns`)
	p.run(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
SELECT id,'briefing',2,'text',repeat('b',64),2,
 '[{"id":"a","prompt":"Balance","answer":"zero"},{"id":"b","prompt":"Status","answer":"ok"}]'
 FROM users WHERE subject='owner';
UPDATE evolution_campaigns SET status='RUNNING',worker='one',lease_expires_at=now()+interval '5 minutes'`)
	p.migrate(40, "down", busy)
	p.run(`UPDATE evolution_campaigns SET status='PENDING_APPROVAL',worker=NULL,lease_expires_at=NULL`)
	p.migrate(40, "down", busy)
	p.run(`UPDATE evolution_campaigns SET status='CANARY_ACTIVE'`)
	p.migrate(40, "down", busy)
	p.run(`UPDATE evolution_campaigns SET status='ROLLED_BACK';
INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
SELECT id,'tenant','briefing',1,'text-trial','QUEUED','{}' FROM users WHERE subject='owner';
INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version)
SELECT id,'shop',1 FROM agent_runs`)
	// An unreviewed enrollment and a text-only campaign allow rollback.
	p.migrate(40, "down", "")
	p.expect(`SELECT to_regclass(format('%I.evolution_briefing_reviews',current_schema())) IS NULL
 AND (SELECT count(*)=2 FROM evolution_campaigns) AND (SELECT count(*)=1 FROM agent_runs)`)
	p.migrate(40, "up", "")
	p.run(`INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version,campaign_id)
SELECT r.id,'shop',1,c.id FROM agent_runs r CROSS JOIN evolution_campaigns c WHERE c.operation_id='event-trial'`)

	p.rejectBriefingWrite(t, "INSERT INTO evolution_briefing_reviews SELECT * FROM evolution_briefing_reviews", "23505")
	for _, fields := range []string{
		"agent_version=0",
		"actual_decision='publish'",
		"expected_decision='suppress',reviewed_at=now()",
		"actual_decision='publish',expected_decision='suppress'",
		"actual_decision='invalid',expected_decision='suppress',reviewed_at=now()",
		"actual_decision='publish',expected_decision='invalid',reviewed_at=now()",
		"consumed_at=now()",
		"actual_decision='publish',expected_decision='publish',reviewed_at=now(),consumed_at=now()",
	} {
		p.rejectBriefingWrite(t, "UPDATE evolution_briefing_reviews SET "+fields, "23514")
	}
	const reviewed = "rollback would discard briefing reviews"
	p.migrate(40, "down", reviewed, `UPDATE evolution_briefing_reviews
 SET actual_decision='publish',expected_decision='publish',reviewed_at=clock_timestamp()`)
	p.expect(`SELECT reviewed_at IS NOT NULL AND consumed_at IS NULL FROM evolution_briefing_reviews`)

	// PurgeSQL removes the creator's campaign and the customer's run separately.
	// Removing a campaign must leave the other principal's run intact.
	p.run(`DELETE FROM evolution_campaigns WHERE operation_id='event-trial'`)
	p.expect(`SELECT NOT EXISTS (SELECT FROM evolution_briefing_reviews) AND EXISTS (SELECT FROM agent_runs)`)
	p.run(`INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version,
 actual_decision,expected_decision,reviewed_at,consumed_at)
 SELECT id,'shop',1,'suppress','publish',now(),now() FROM agent_runs`)
	p.migrate(40, "down", reviewed)
	p.run("DELETE FROM agent_runs")
	p.expect(`SELECT NOT EXISTS (SELECT FROM evolution_briefing_reviews)`)
	p.migrate(40, "down", "")
}

func TestUpgrade0039ManagedEventReceipts(t *testing.T) {
	p := newBriefingUpgradeProbe(t)
	// A canceled subscription can have both prior firings and discarded
	// events. A different trigger can occupy a sequence inside a valid slot.
	p.run(`INSERT INTO triggers(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,kind,
 instruction,creation_hash,operation_id,coalesce_window_ms,max_batch_size,status)
 SELECT 'app.shop','customer','buyer','HUMAN',s.id,s.agent_id,'EVENT_STREAM',
 'brief',sha256('brief'::bytea),v.op,1000,2,v.state
 FROM sessions s CROSS JOIN (VALUES ('one','CANCELED'),('two','ACTIVE')) AS v(op,state);
INSERT INTO trigger_event_buffer(seq_no,trigger_id,external_event_id,payload_hash,consumed_at,payload)
 OVERRIDING SYSTEM VALUE
 SELECT v.n,t.id,v.ext,sha256('hash'::bytea),CASE WHEN v.n<>16 THEN now() END,
        CASE WHEN v.n=16 THEN '{"pending":true}'::jsonb END
 FROM (VALUES (11,'one','first'),(12,'two','other'),(13,'one','second'),
              (14,'one','canceled'),(15,'two','incomplete'),(16,'two','pending')) v(n,op,ext)
 JOIN triggers t ON t.operation_id=v.op;
UPDATE agent_runs SET input='{"analysis_only":true,"participant":{"actor_type":"HUMAN","actor_id":"buyer"},
 "events":[{"seq_no":11,"external_event_id":"first"},{"seq_no":13,"external_event_id":"second"}]}';
INSERT INTO trigger_firings(trigger_id,slot_key,run_id)
 SELECT t.id,'batch:11:13',r.id FROM triggers t CROSS JOIN agent_runs r WHERE t.operation_id='one';
WITH admitted AS (
 INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,origin,input,agent_version)
 SELECT gen_random_uuid(),user_id,tenant_subject,dot_id,session_id,mode,status,origin,
 '{"analysis_only":true,"participant":{"actor_type":"HUMAN","actor_id":"buyer"},
 "events":[{"seq_no":15,"external_event_id":"incomplete"},{"seq_no":17,"external_event_id":"absent"}]}',1
 FROM agent_runs RETURNING id
)
INSERT INTO trigger_firings(trigger_id,slot_key,run_id)
 SELECT t.id,'batch:15:17',r.id FROM triggers t CROSS JOIN admitted r WHERE t.operation_id='two';`)
	p.migrate(40, "up", "")
	p.expect(`SELECT count(*)=6 AND count(run_id)=2 AND count(batch_size)=2
 AND count(*) FILTER (WHERE seq_no IN (11,13) AND batch_size=2
   AND run_id=(SELECT run_id FROM trigger_firings WHERE slot_key='batch:11:13'))=2
 AND count(*) FILTER (WHERE seq_no=16 AND consumed_at IS NULL AND payload='{"pending":true}')=1
 AND NOT EXISTS (SELECT FROM evolution_briefing_reviews) FROM trigger_event_buffer`)
	p.migrate(41, "up", "")
	p.rejectPartial(t, "ALTER TABLE trigger_event_buffer RENAME COLUMN batch_size TO missing")
	p.rejectPartial(t, "ALTER TABLE trigger_event_buffer ALTER CONSTRAINT trigger_event_buffer_run_id_fkey NOT DEFERRABLE")
	p.rejectPartial(t, "DROP INDEX trigger_buffer_run")
	p.migrate(41, "down", "")
	for _, fields := range []string{
		"run_id=NULL", "batch_size=NULL", "batch_size=0", "batch_size=33",
		"payload='{}'", "consumed_at=NULL,payload='{}'",
	} {
		p.rejectBriefingWrite(t, "UPDATE trigger_event_buffer SET "+fields+" WHERE seq_no=11", "23514")
	}
	p.rejectBriefingWrite(t, "UPDATE trigger_event_buffer SET run_id=gen_random_uuid() WHERE seq_no=11", "23503")
	p.migrate(40, "down", "")
	p.expect(`SELECT (SELECT count(*)=6 FROM trigger_event_buffer) AND (SELECT count(*)=2 FROM trigger_firings)
 AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='trigger_event_buffer'::regclass
 AND attname IN ('run_id','batch_size') AND NOT attisdropped)`)
	p.migrate(40, "up", "")
	p.expect("SELECT count(run_id)=2 FROM trigger_event_buffer")

	// Admit a batch before inserting its run and then follow PurgeSQL order.
	p.run(`BEGIN;
UPDATE trigger_event_buffer SET consumed_at=now(),payload=NULL,run_id='00000000-0000-4000-9000-000000000001',batch_size=1
 WHERE seq_no=16;
INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,origin,input,agent_version)
 SELECT '00000000-0000-4000-9000-000000000001',user_id,tenant_subject,dot_id,session_id,mode,status,origin,input,1
 FROM agent_runs LIMIT 1;
COMMIT;`)
	p.expect("SELECT count(run_id)=3 FROM trigger_event_buffer")
	p.run(`BEGIN; DELETE FROM trigger_event_buffer; DELETE FROM trigger_firings;
 DELETE FROM triggers; DELETE FROM agent_runs; COMMIT;`)
	p.expect("SELECT NOT EXISTS (SELECT FROM agent_runs)")
}
