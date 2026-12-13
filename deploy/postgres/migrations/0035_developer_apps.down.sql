BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE tenant_apps IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=35) THEN
        RAISE EXCEPTION 'migration 0035 rollback requires schema version 35';
    END IF;
    IF EXISTS (SELECT FROM tenant_apps WHERE developer_managed) THEN
        RAISE EXCEPTION 'decommission developer apps before removing their authorization boundary';
    END IF;
END $$;
DROP FUNCTION lamp_business_canary_authorized(text,text,uuid);
DROP FUNCTION lamp_business_agent_authorized(text,text,uuid);
DROP TRIGGER fence_developer_app ON tenant_apps;
DROP FUNCTION lamp_fence_developer_app();
DROP TABLE developer_app_key_history;
DROP INDEX tenant_apps_developer_agent;
DROP INDEX tenant_apps_developer_canary;
DROP INDEX tenant_apps_creator;
ALTER TABLE tenant_apps
    DROP CONSTRAINT tenant_apps_developer_binding,
    DROP COLUMN developer_canary_enabled,
    DROP COLUMN developer_agent_id,
    DROP COLUMN developer_user_id,
    DROP COLUMN developer_managed;
UPDATE lamp_schema_version SET version=34 WHERE id=1 AND version=35;
COMMIT;
