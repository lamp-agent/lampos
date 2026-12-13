BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE evolution_campaigns, evolution_business_runs IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=37) THEN
        RAISE EXCEPTION 'migration 0037 rollback requires schema version 37';
    END IF;
    IF EXISTS (SELECT FROM evolution_business_runs)
       OR EXISTS (SELECT FROM evolution_campaigns WHERE business_app_id IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback would discard business campaign attribution';
    END IF;
END $$;
DROP TRIGGER observe_business_feedback ON run_stream_events;
DROP TRIGGER observe_business_turn ON agent_runs;
DROP FUNCTION lamp_observe_business_run();
DROP TRIGGER enroll_business_run ON agent_runs;
DROP FUNCTION lamp_enroll_business_run();
DROP TABLE evolution_business_runs;
DROP FUNCTION lamp_business_session_authorized(uuid);
DROP TRIGGER guard_enrollment_audience ON evolution_canary_enrollments;
DROP FUNCTION lamp_guard_enrollment_audience();
DROP TRIGGER pin_session_business ON sessions;
DROP FUNCTION lamp_pin_business_session();
DROP TRIGGER pin_campaign_target ON evolution_campaigns;
DROP FUNCTION lamp_pin_business_audience();
ALTER TABLE evolution_canary_enrollments DROP COLUMN business_app_id;
ALTER TABLE evolution_campaigns DROP COLUMN business_feedback_count, DROP COLUMN business_app_id;
UPDATE lamp_schema_version SET version=36 WHERE id=1 AND version=37;
COMMIT;
