BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=40 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0041 requires schema version 40';
    END IF;
END $$;

-- A correct publish decision says nothing about the accuracy of the text.
-- Keep historical reviews and decision-only reviews ungraded for content.
ALTER TABLE evolution_briefing_reviews
    ADD COLUMN content_verdict text,
    ADD CONSTRAINT briefing_review_content_verdict CHECK (
        content_verdict IS NULL OR (
            content_verdict IN ('correct','incorrect') AND reviewed_at IS NOT NULL
            AND actual_decision='publish' AND expected_decision='publish'
        )
    ),
    DROP CONSTRAINT briefing_review_consumed_error,
    ADD CONSTRAINT briefing_review_consumed_error CHECK (
        consumed_at IS NULL OR (reviewed_at IS NOT NULL AND
            (actual_decision<>expected_decision OR content_verdict='incorrect') IS TRUE)
    );

DROP INDEX evolution_briefing_pending;
CREATE INDEX evolution_briefing_pending_errors ON evolution_briefing_reviews(business_app_id,agent_version,reviewed_at,run_id)
    WHERE (actual_decision<>expected_decision OR content_verdict='incorrect') AND consumed_at IS NULL;

UPDATE lamp_schema_version SET version=41 WHERE id=1 AND version=40;
COMMIT;
