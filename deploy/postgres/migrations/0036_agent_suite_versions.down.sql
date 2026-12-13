BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE evolution_campaigns, evolution_agent_suites IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=36) THEN
        RAISE EXCEPTION 'migration 0036 rollback requires schema version 36';
    END IF;
    IF EXISTS (SELECT FROM evolution_agent_suites) THEN
        RAISE EXCEPTION 'rollback would lose owner evaluation suites';
    END IF;
END $$;
DROP TRIGGER pin_campaign_suite ON evolution_campaigns;
DROP FUNCTION lamp_pin_campaign_suite();
DROP FUNCTION lamp_canary_suite_eligible(uuid,text,integer);
ALTER TABLE evolution_campaigns DROP COLUMN suite_version;
DROP TABLE evolution_agent_suites;
DROP FUNCTION lamp_check_agent_suite_version();
UPDATE lamp_schema_version SET version=35 WHERE id=1 AND version=36;
COMMIT;
