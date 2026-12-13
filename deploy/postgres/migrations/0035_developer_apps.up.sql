BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=34) THEN
        RAISE EXCEPTION 'migration 0035 requires schema version 34';
    END IF;
END $$;

-- Operator applications keep their existing policy. Self-service applications
-- are bound to one creator and one Agent for their entire lifetime. Losing a
-- creator must never turn this into an operator-owned application.
ALTER TABLE tenant_apps
    ADD COLUMN developer_managed boolean NOT NULL DEFAULT false,
    ADD COLUMN developer_user_id uuid REFERENCES users(id) ON DELETE SET NULL,
    ADD COLUMN developer_agent_id text,
    ADD COLUMN developer_canary_enabled boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT tenant_apps_developer_binding CHECK (
      (NOT developer_managed AND developer_user_id IS NULL AND developer_agent_id IS NULL AND NOT developer_canary_enabled)
      OR (developer_managed AND traffic_class='LIVE' AND developer_agent_id IS NOT NULL
          AND allowed_agent_ids=jsonb_build_array(developer_agent_id)
          AND webhook_url='' AND interop_config IS NULL)
    ) NOT VALID;
CREATE INDEX tenant_apps_creator ON tenant_apps(developer_user_id,created_at DESC,id)
    WHERE developer_managed;
CREATE INDEX tenant_apps_developer_agent ON tenant_apps(developer_agent_id,developer_user_id)
    WHERE developer_managed AND status='ACTIVE';
-- A campaign has a single accountable, immutable enrollment cohort.
CREATE UNIQUE INDEX tenant_apps_developer_canary ON tenant_apps(developer_agent_id)
    WHERE developer_managed AND developer_canary_enabled AND status='ACTIVE';

-- Neither a rolling deployment nor a configuration import may turn a personal
-- grant into an operator app, move its audience or revive a disabled binding.
CREATE FUNCTION lamp_fence_developer_app() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.developer_managed IS DISTINCT FROM OLD.developer_managed OR
       (OLD.developer_managed AND (
            NEW.id IS DISTINCT FROM OLD.id
         OR NEW.data_region IS DISTINCT FROM OLD.data_region
         OR NEW.developer_agent_id IS DISTINCT FROM OLD.developer_agent_id
         OR NEW.developer_canary_enabled IS DISTINCT FROM OLD.developer_canary_enabled
         OR (NEW.developer_user_id IS DISTINCT FROM OLD.developer_user_id AND NEW.developer_user_id IS NOT NULL)
         OR (OLD.status='DISABLED' AND NEW.status<>'DISABLED'))) THEN
        RAISE EXCEPTION 'immutable developer application binding' USING ERRCODE='23514';
    END IF;
    -- The FK is SET NULL so erasing the creator never cascades into another
    -- principal's business history. Retain only a disabled, unnamed binding.
    IF OLD.developer_managed AND OLD.developer_user_id IS NOT NULL AND NEW.developer_user_id IS NULL THEN
        NEW.status := 'DISABLED';
        NEW.name := 'Removed application';
        NEW.revision := OLD.revision+1;
        NEW.updated_at := clock_timestamp();
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER fence_developer_app BEFORE UPDATE ON tenant_apps
    FOR EACH ROW EXECUTE FUNCTION lamp_fence_developer_app();

-- Only the active digest authenticates. These fingerprints prevent a retired
-- credential being reissued by a later rotation, even for a different app.
CREATE TABLE developer_app_key_history (
    app_id text NOT NULL REFERENCES tenant_apps(id) ON DELETE CASCADE,
    revision bigint NOT NULL CHECK (revision>0),
    key_fingerprint bytea NOT NULL UNIQUE CHECK (octet_length(key_fingerprint)=32),
    PRIMARY KEY (app_id,revision)
);

CREATE FUNCTION lamp_business_agent_authorized(p_app text,p_agent text,p_owner uuid)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM tenant_apps a JOIN users u ON u.id=a.developer_user_id
        JOIN agent_definitions d ON d.owner_user_id=u.id AND d.id=a.developer_agent_id
        WHERE a.id=p_app AND a.developer_managed AND a.status='ACTIVE' AND a.traffic_class='LIVE'
          AND u.id=p_owner AND NOT u.erasing AND u.traffic_class='LIVE'
          AND d.id=p_agent AND d.status='ACTIVE' AND d.visibility IN ('PUBLIC','PRIVATE')
          AND a.allowed_agent_ids=jsonb_build_array(p_agent)
    )
$$;

CREATE FUNCTION lamp_business_canary_authorized(p_app text,p_agent text,p_owner uuid)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT lamp_business_agent_authorized(p_app,p_agent,p_owner)
       AND EXISTS (SELECT FROM tenant_apps WHERE id=p_app AND developer_canary_enabled)
$$;

UPDATE lamp_schema_version SET version=35 WHERE id=1 AND version=34;
COMMIT;
