BEGIN;
SET LOCAL lock_timeout = '5s';
-- Wait for any final review before checking for evidence, then hold the
-- lock through the DDL so that a new verdict cannot slip past the guard.
LOCK TABLE evolution_campaigns IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE evolution_briefing_reviews IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=41 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0041 rollback requires schema version 41';
    END IF;
    IF EXISTS (SELECT FROM evolution_briefing_reviews WHERE content_verdict IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback would discard briefing content verdicts';
    END IF;
    -- The campaign may outlive its source reviews after an owner erasure.
    IF EXISTS (
        SELECT FROM evolution_campaigns
        WHERE policy->>'_briefing_gate'='training_content_v4'
           OR (policy->'_business_feedback_reasons') ? 'incorrect_briefing'
    ) THEN
        RAISE EXCEPTION 'rollback cannot preserve briefing content campaigns';
    END IF;
END $$;

DROP INDEX evolution_briefing_pending_errors;
ALTER TABLE evolution_briefing_reviews
    DROP CONSTRAINT briefing_review_content_verdict,
    DROP CONSTRAINT briefing_review_consumed_error,
    DROP COLUMN content_verdict,
    ADD CONSTRAINT briefing_review_consumed_error CHECK (
        consumed_at IS NULL OR (reviewed_at IS NOT NULL AND actual_decision<>expected_decision)
    );
CREATE INDEX evolution_briefing_pending ON evolution_briefing_reviews(business_app_id,agent_version,reviewed_at,run_id)
    WHERE actual_decision<>expected_decision AND consumed_at IS NULL;

UPDATE lamp_schema_version SET version=40 WHERE id=1 AND version=41;
COMMIT;
