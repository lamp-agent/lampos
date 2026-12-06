BEGIN;
SET LOCAL lock_timeout = '5s';

-- Change reloptions only. Existing pages adopt the fill factor during normal turnover.
ALTER TABLE agent_runs SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE outbox_events SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE trigger_firings SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE swarm_groups SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

-- New installations only. Never treat a legacy plaintext value as a ciphertext.
ALTER TABLE tenant_apps ADD CONSTRAINT tenant_webhook_envelope CHECK (
    (webhook_url='' AND webhook_signing_secret=''::bytea) OR
    (webhook_url<>'' AND octet_length(webhook_signing_secret) BETWEEN 100 AND 131072
     AND substring(webhook_signing_secret FROM 1 FOR 8)='lamp:v1:'::bytea));
ALTER TABLE a2a_push_configs DROP CONSTRAINT a2a_push_configs_signing_key_check,
    ADD CONSTRAINT a2a_push_envelope CHECK (
        octet_length(signing_key) BETWEEN 100 AND 131072 AND substring(signing_key FROM 1 FOR 8)='lamp:v1:'::bytea);
CREATE TABLE user_credentials (
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('third_party','mcp','webhook')),
    provider text NOT NULL CHECK (octet_length(provider) BETWEEN 1 AND 255),
    secret bytea NOT NULL CHECK (octet_length(secret) BETWEEN 100 AND 131072 AND substring(secret FROM 1 FOR 8)='lamp:v1:'::bytea),
    PRIMARY KEY (user_id,kind,provider)
);

ALTER TABLE users ADD COLUMN data_region text NOT NULL DEFAULT 'default' CHECK (data_region ~ '^[a-z][a-z0-9-]{0,31}$');

ALTER TABLE tenant_apps ADD COLUMN data_region text NOT NULL DEFAULT 'default' CHECK (data_region ~ '^[a-z][a-z0-9-]{0,31}$');

ALTER TABLE computer_nodes ADD COLUMN data_region text NOT NULL DEFAULT 'default' CHECK (data_region ~ '^[a-z][a-z0-9-]{0,31}$');

-- One primary owns one storage cell. Only the runtime publishes this digest.
-- Moving a cell requires a coordinated, offline migration of its data.
CREATE TABLE erasure_storage_binding (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32)
);
CREATE FUNCTION lamp_reject_storage_rebinding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'storage binding is immutable' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER erasure_storage_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON erasure_storage_binding
    FOR EACH STATEMENT EXECUTE FUNCTION lamp_reject_storage_rebinding();

-- The hash tombstone fences re-registration. Remove both cleartext identifiers
-- atomically with the owner's SQL data, before the scheduler signs the receipt.
CREATE TABLE erasure_jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_hash bytea UNIQUE NOT NULL CHECK (octet_length(owner_hash)=32),
    tenant_id text,
    subject text,
    step integer NOT NULL DEFAULT 0 CHECK (step BETWEEN 0 AND 5),
    epoch bigint NOT NULL DEFAULT 0 CHECK (epoch>=0),
    claim_until timestamptz,
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts>=0),
    receipt text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    CHECK ((step<4 AND tenant_id IS NOT NULL AND subject IS NOT NULL
            AND owner_hash=sha256(sha256(convert_to(tenant_id,'UTF8')) || convert_to(subject,'UTF8')))
        OR (step>=4 AND tenant_id IS NULL AND subject IS NULL)),
    CHECK ((step=5 AND completed_at IS NOT NULL AND receipt IS NOT NULL AND receipt<>'' AND claim_until IS NULL)
        OR (step<5 AND completed_at IS NULL AND receipt IS NULL))
);
CREATE INDEX erasure_jobs_ready ON erasure_jobs(available_at,id) WHERE completed_at IS NULL;

-- Erasure is authorized by the durable job and scoped to one transaction.
ALTER TABLE users ADD COLUMN erasing boolean NOT NULL DEFAULT false;

-- Serialize bootstrap (including ON CONFLICT) against admission even when
-- there is no user row yet. The hash survives completion, the PII does not.
CREATE FUNCTION lamp_check_erased_subject(t bytea, s text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE digest bytea := sha256(t || convert_to(s, 'UTF8'));
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(encode(digest,'hex'), 26));
    IF EXISTS (SELECT FROM erasure_jobs WHERE owner_hash=digest) THEN
        RAISE EXCEPTION 'owner erased or erasing' USING ERRCODE='23514';
    END IF;
END $$;
CREATE FUNCTION lamp_guard_subject() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='users' THEN
        PERFORM lamp_check_erased_subject(NEW.tenant_id,NEW.subject);
    ELSIF TG_TABLE_NAME='auth_refresh_grants' THEN
        PERFORM lamp_check_erased_subject(sha256(convert_to(NEW.tenant_subject,'UTF8')),NEW.user_subject);
    ELSE
        PERFORM lamp_check_erased_subject(sha256(convert_to(NEW.tenant_id,'UTF8')),NEW.user_id);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER erasure_bootstrap BEFORE INSERT OR UPDATE OF tenant_id,subject ON users
 FOR EACH ROW EXECUTE FUNCTION lamp_guard_subject();
CREATE TRIGGER erasure_refresh BEFORE INSERT ON auth_refresh_grants
 FOR EACH ROW EXECUTE FUNCTION lamp_guard_subject();
CREATE TRIGGER erasure_interop BEFORE INSERT ON interop_tasks
 FOR EACH ROW EXECUTE FUNCTION lamp_guard_subject();

-- An in-flight admission holds a key-share lock until commit. FenceSQL
-- takes FOR UPDATE and therefore sees and cancels all admitted work.
CREATE FUNCTION lamp_guard_erasing_owner() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_id uuid;
BEGIN
    IF TG_ARGV[0]='dot' THEN
        SELECT user_id INTO owner_id FROM dots WHERE id=NEW.dot_id;
    ELSIF TG_ARGV[0]='session' THEN
        SELECT d.user_id INTO owner_id FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=NEW.session_id;
    ELSE
        owner_id:=NEW.user_id;
    END IF;
    PERFORM 1 FROM users WHERE id=owner_id AND NOT erasing FOR KEY SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'owner unavailable' USING ERRCODE='23514'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER erasure_run BEFORE INSERT ON agent_runs FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER erasure_session BEFORE INSERT ON sessions FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('dot');
CREATE TRIGGER erasure_event BEFORE INSERT ON session_events FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('session');
CREATE TRIGGER erasure_trigger BEFORE INSERT ON triggers FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('session');
CREATE TRIGGER erasure_campaign BEFORE INSERT ON evolution_campaigns FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER erasure_artifact BEFORE INSERT ON artifacts FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('session');
CREATE TRIGGER erasure_mutation BEFORE INSERT ON speculative_mutations FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER erasure_timeline BEFORE INSERT ON session_timeline_operations FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER erasure_memory BEFORE INSERT OR UPDATE ON memories FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('dot');
CREATE TRIGGER erasure_credential BEFORE INSERT OR UPDATE ON user_credentials FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER erasure_canvas BEFORE INSERT OR UPDATE ON canvas_documents FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');

-- Keep append-only UPDATE/TRUNCATE rejection. Only an admitted, fenced owner
-- can lose rows, and every deleted row must belong to that exact owner.
CREATE FUNCTION lamp_erasing_owner() RETURNS uuid LANGUAGE sql STABLE AS $$
    SELECT u.id FROM users u JOIN erasure_jobs e ON e.owner_hash=sha256(u.tenant_id || convert_to(u.subject,'UTF8'))
     WHERE u.id=nullif(current_setting('lamp.erasing_user', true),'')::uuid AND u.erasing AND e.completed_at IS NULL
       AND e.step=3 AND e.claim_until>statement_timestamp()
$$;
CREATE FUNCTION lamp_guard_erasure_delete() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE subject_id uuid;
BEGIN
    IF TG_TABLE_NAME='sessions' THEN
        SELECT user_id INTO subject_id FROM dots WHERE id=OLD.dot_id;
    ELSE
        SELECT d.user_id INTO subject_id FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=OLD.session_id;
    END IF;
    IF subject_id IS NULL OR subject_id IS DISTINCT FROM lamp_erasing_owner() THEN
        RAISE EXCEPTION 'canonical history is immutable' USING ERRCODE='23514';
    END IF;
    RETURN OLD;
END $$;
DROP TRIGGER events_append_only ON session_events;
CREATE TRIGGER events_append_only BEFORE UPDATE OR TRUNCATE ON session_events FOR EACH STATEMENT EXECUTE FUNCTION lamp_reject_event_mutation();
CREATE TRIGGER erasure_event_delete BEFORE DELETE ON session_events FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasure_delete();
DROP TRIGGER canvas_revisions_immutable ON canvas_revisions;
CREATE TRIGGER canvas_revisions_immutable BEFORE UPDATE OR TRUNCATE ON canvas_revisions FOR EACH STATEMENT EXECUTE FUNCTION lamp_reject_event_mutation();
CREATE TRIGGER erasure_canvas_delete BEFORE DELETE ON canvas_revisions FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasure_delete();
DROP TRIGGER sessions_guard ON sessions;
CREATE TRIGGER sessions_guard BEFORE UPDATE ON sessions FOR EACH ROW EXECUTE FUNCTION lamp_guard_session();
CREATE TRIGGER erasure_primary_delete BEFORE DELETE ON sessions FOR EACH ROW WHEN (OLD.kind='PRIMARY_DOT') EXECUTE FUNCTION lamp_guard_erasure_delete();

-- The two back-references form cycles with session_events. Only the purge
-- transaction defers their check while removing both ends.
ALTER TABLE sessions ALTER CONSTRAINT sessions_parent_session_id_spawned_from_event_id_fkey DEFERRABLE INITIALLY IMMEDIATE;
ALTER TABLE sessions ALTER CONSTRAINT sessions_id_latest_summary_event_id_fkey DEFERRABLE INITIALLY IMMEDIATE;

-- Shared Agent IDs may be referenced by other owners' histories. Only the
-- erasing creator's immutable revisions can be scrubbed into empty shells.
CREATE OR REPLACE FUNCTION lamp_protect_agent_blueprint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (to_jsonb(OLD)-'lifecycle_state'-'rolled_back') IS DISTINCT FROM (to_jsonb(NEW)-'lifecycle_state'-'rolled_back')
    AND NOT EXISTS (SELECT FROM agent_definitions WHERE id=OLD.agent_id AND owner_user_id=lamp_erasing_owner()) THEN
   RAISE EXCEPTION 'agent version content is immutable' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END;
$$;

COMMIT;
