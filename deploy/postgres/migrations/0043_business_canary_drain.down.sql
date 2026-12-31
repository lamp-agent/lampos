BEGIN;
SET LOCAL lock_timeout = '5s';
-- Fence both admissions and new closures until the rollback commits.
LOCK TABLE agent_runs, evolution_campaigns IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=43 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0043 rollback requires schema version 43';
    END IF;
    IF EXISTS (SELECT FROM evolution_campaigns WHERE enrollment_closed_at IS NOT NULL AND status='CANARY_ACTIVE') THEN
        RAISE EXCEPTION 'finish or roll back the draining business canary first';
    END IF;
    IF EXISTS (SELECT FROM agent_runs WHERE canary_baseline_epoch IS NOT NULL
               AND status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')) THEN
        RAISE EXCEPTION 'finish displaced baseline turns first';
    END IF;
END $$;

DROP TRIGGER guard_drain_deadline ON evolution_campaigns;
DROP TRIGGER guard_closed_briefing ON evolution_briefing_reviews;
DROP TRIGGER guard_closed_enrollment ON evolution_canary_enrollments;
DROP TRIGGER route_draining_turn ON agent_runs;
DROP TRIGGER pin_session_drain ON sessions;
DROP FUNCTION lamp_guard_drain_deadline(), lamp_trial_deadline(timestamptz,timestamptz,integer),
    lamp_guard_closed_enrollment(), lamp_route_draining_turn(), lamp_pin_draining_room(),
    lamp_business_pin(uuid,text,text,integer,boolean);
ALTER TABLE agent_runs DROP COLUMN canary_baseline_epoch;
ALTER TABLE evolution_campaigns DROP COLUMN enrollment_closed_at;
ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 41;
UPDATE lamp_schema_version SET version=42,min_binary_version=41 WHERE id=1 AND version=43;
COMMIT;
