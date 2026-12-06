BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=29) THEN
        RAISE EXCEPTION 'rollback 0029 requires schema version 29';
    END IF;
END $$;

DROP TABLE user_oauth_connections;
DROP TABLE oidc_identities;
DROP TABLE org_memberships;
DROP TABLE organizations;

UPDATE lamp_schema_version SET version=28 WHERE id=1 AND version=29;
COMMIT;
