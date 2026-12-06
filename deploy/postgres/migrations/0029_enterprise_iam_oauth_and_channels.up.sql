BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=28) THEN
        RAISE EXCEPTION 'migration 0029 requires schema version 28';
    END IF;
END $$;

CREATE TABLE organizations (
    id text PRIMARY KEY,
    name text NOT NULL,
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','SUSPENDED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE org_memberships (
    org_id text NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('owner','admin','member','viewer')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (org_id, user_id)
);
CREATE INDEX org_memberships_user ON org_memberships (user_id);

CREATE TABLE oidc_identities (
    provider_id text NOT NULL,
    issuer text NOT NULL,
    subject text NOT NULL,
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    email text NOT NULL DEFAULT '',
    linked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (provider_id, subject)
);
CREATE INDEX oidc_identities_user ON oidc_identities (user_id);

CREATE TABLE user_oauth_connections (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    provider text NOT NULL CHECK (provider IN ('github','google','notion','slack','linear')),
    account_label text NOT NULL DEFAULT '',
    scopes jsonb NOT NULL DEFAULT '[]'::jsonb,
    encrypted_access_token bytea NOT NULL,
    encrypted_refresh_token bytea,
    token_nonce bytea,
    key_version text NOT NULL,
    expires_at timestamptz,
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','REVOKED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (user_id, provider, account_label),
    CHECK (jsonb_typeof(scopes)='array'),
    CONSTRAINT oauth_token_envelopes CHECK (
        token_nonce IS NULL AND (
            (status='ACTIVE' AND octet_length(encrypted_access_token) BETWEEN 100 AND 131072
                AND substring(encrypted_access_token FROM 1 FOR 8)='lamp:v1:'::bytea
                AND (encrypted_refresh_token IS NULL OR (octet_length(encrypted_refresh_token) BETWEEN 100 AND 131072
                    AND substring(encrypted_refresh_token FROM 1 FOR 8)='lamp:v1:'::bytea)))
            OR (status='REVOKED' AND encrypted_access_token=''::bytea AND encrypted_refresh_token IS NULL)
        )
    )
);

CREATE TRIGGER erasure_org_membership BEFORE INSERT OR UPDATE ON org_memberships
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER erasure_oidc_identity BEFORE INSERT OR UPDATE ON oidc_identities
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER erasure_oauth_connection BEFORE INSERT OR UPDATE ON user_oauth_connections
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');

UPDATE lamp_schema_version SET version=29 WHERE id=1 AND version=28;
COMMIT;
