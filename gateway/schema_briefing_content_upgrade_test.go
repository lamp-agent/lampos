package gateway

import (
	"testing"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func TestUpgrade0040BriefingContentVerdicts(t *testing.T) {
	p := newBriefingUpgradeProbe(t)
	p.migrate(40, "up", "")
	p.run(`INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version,
 actual_decision,expected_decision,reviewed_at,consumed_at)
 SELECT id,'shop',1,'suppress','publish',now(),now() FROM agent_runs;
WITH admitted AS (
 INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,origin,input,agent_version)
 SELECT gen_random_uuid(),user_id,tenant_subject,dot_id,session_id,mode,status,origin,input,1
 FROM agent_runs RETURNING id
)
INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version,
 actual_decision,expected_decision,reviewed_at)
 SELECT id,'shop',1,'publish','publish',now() FROM admitted`)
	p.rejectPartial(t, "UPDATE lamp_schema_version SET version=$1 WHERE id=1", lifecycle.PostgreSQLVersion)
	p.migrate(41, "up", "")
	p.expect(`SELECT count(*)=2 AND count(content_verdict)=0 AND count(consumed_at)=1
 FROM evolution_briefing_reviews`)
	p.migrate(42, "up", "")
	for _, statement := range []string{
		"ALTER TABLE evolution_briefing_reviews RENAME COLUMN content_verdict TO missing",
		"ALTER TABLE evolution_briefing_reviews DROP CONSTRAINT briefing_review_content_verdict",
		"ALTER TABLE evolution_briefing_reviews DROP CONSTRAINT briefing_review_consumed_error",
		"ALTER INDEX evolution_briefing_pending_errors RENAME TO evolution_briefing_pending",
	} {
		p.rejectPartial(t, statement)
	}
	p.migrate(42, "down", "")
	// An upgrade with no content evidence is reversible, including a
	// consumed false negative. A second upgrade must not infer a verdict.
	p.migrate(41, "down", "")
	p.expect(`SELECT count(*)=2 AND count(reviewed_at)=2 AND count(consumed_at)=1
 AND to_regclass(format('%I.evolution_briefing_pending',current_schema())) IS NOT NULL
 AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='evolution_briefing_reviews'::regclass
 AND attname='content_verdict' AND NOT attisdropped) FROM evolution_briefing_reviews`)
	const published = " WHERE actual_decision='publish'"
	const update = "UPDATE evolution_briefing_reviews SET "
	p.rejectWrite(t, update+"consumed_at=now()"+published, "23514")
	p.migrate(41, "up", "")
	for _, fields := range []string{
		"content_verdict='other'",
		"content_verdict='incorrect',actual_decision=NULL,expected_decision=NULL,reviewed_at=NULL",
		"content_verdict='incorrect',actual_decision='suppress'",
		"content_verdict='correct',expected_decision='suppress'",
		"content_verdict='correct',actual_decision='suppress',expected_decision='suppress'",
		"content_verdict='correct',consumed_at=now()",
		"consumed_at=now()",
	} {
		p.rejectWrite(t, update+fields+published, "23514")
	}
	const verdict = "rollback would discard briefing content verdicts"
	p.migrate(41, "down", verdict, update+"content_verdict='correct'"+published)
	p.expect("SELECT content_verdict='correct' AND consumed_at IS NULL FROM evolution_briefing_reviews" + published)
	p.run(update + "content_verdict='incorrect'" + published)
	p.migrate(41, "down", verdict)
	p.run(update + "consumed_at=now()" + published)
	p.migrate(41, "down", verdict)
	p.expect("SELECT content_verdict='incorrect' AND consumed_at IS NOT NULL FROM evolution_briefing_reviews" + published)

	// Customer erasure can remove the source rows while the creator still
	// owns a campaign. Either persisted policy marker must fence rollback.
	p.run("DELETE FROM agent_runs")
	p.expect("SELECT NOT EXISTS (SELECT FROM evolution_briefing_reviews)")
	const campaign = "rollback cannot preserve briefing content campaigns"
	p.migrate(41, "down", campaign, `INSERT INTO evolution_campaigns(
 user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
 SELECT id,'tenant','briefing',1,'content-trial','QUEUED','{"_briefing_gate":"training_content_v4"}'
 FROM users WHERE subject='owner'`)
	p.run(`UPDATE evolution_campaigns SET status='ROLLED_BACK',
 policy='{"_business_feedback_reasons":{"incorrect_briefing":1}}'`)
	p.migrate(41, "down", campaign)
	p.expect(`SELECT policy#>>'{_business_feedback_reasons,incorrect_briefing}'='1' FROM evolution_campaigns`)
}
