BEGIN;
SET LOCAL lock_timeout = '5s';
-- Serialize the checks with a late review or campaign admission. Check the
-- pinned revision even when the creator has published a newer text suite.
LOCK TABLE evolution_agent_suites, evolution_campaigns, evolution_briefing_reviews IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=40 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0040 rollback requires schema version 40';
    END IF;
    IF EXISTS (SELECT FROM evolution_briefing_reviews WHERE reviewed_at IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback would discard briefing reviews';
    END IF;
    IF EXISTS (
        SELECT FROM evolution_campaigns c
        JOIN evolution_agent_suites s ON s.user_id=c.user_id AND s.agent_id=c.agent_id AND s.version=c.suite_version
        WHERE c.business_app_id IS NOT NULL
          AND c.status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE')
          AND EXISTS (SELECT FROM jsonb_array_elements(s.cases) AS e(item)
                      WHERE nullif(item->>'event_payload','') IS NOT NULL)
    ) THEN
        RAISE EXCEPTION 'finish business event campaigns before rollback';
    END IF;
END $$;
ALTER TABLE trigger_event_buffer DROP COLUMN batch_size, DROP COLUMN run_id;
DROP TABLE evolution_briefing_reviews;
UPDATE lamp_schema_version SET version=39 WHERE id=1 AND version=40;
COMMIT;
