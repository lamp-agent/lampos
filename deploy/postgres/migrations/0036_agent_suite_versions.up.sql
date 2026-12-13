BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=35) THEN
        RAISE EXCEPTION 'migration 0036 requires schema version 35';
    END IF;
END $$;

-- The user key is the internal UUID of a tenant/subject pair. Agent IDs
-- alone, installation, and an acting participant never confer ownership.
CREATE TABLE evolution_agent_suites (
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    agent_id text COLLATE "C" NOT NULL REFERENCES agent_definitions(id) ON DELETE CASCADE,
    version integer NOT NULL CHECK (version>0),
    operation_id text NOT NULL CHECK (octet_length(operation_id) BETWEEN 1 AND 200),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    case_count integer NOT NULL CHECK (case_count BETWEEN 1 AND 32),
    cases jsonb NOT NULL CHECK (jsonb_typeof(cases)='array' AND jsonb_array_length(cases)=case_count),
    canary_eligible boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(user_id,agent_id,version),
    UNIQUE(user_id,agent_id,version,digest),
    UNIQUE(user_id,agent_id,operation_id)
);
CREATE TRIGGER erasure_agent_suite BEFORE INSERT ON evolution_agent_suites
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER live_agent_suite BEFORE INSERT ON evolution_agent_suites
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_evolution_owner();

CREATE FUNCTION lamp_check_agent_suite_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.user_id=lamp_erasing_owner() THEN
            RETURN OLD;
        END IF;
    END IF;
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'agent suite versions are immutable' USING ERRCODE='23514';
    END IF;
    PERFORM 1 FROM agent_definitions WHERE id=NEW.agent_id AND owner_user_id=NEW.user_id
        AND visibility IN ('PRIVATE','PUBLIC') AND status='ACTIVE' FOR UPDATE;
    IF NOT FOUND OR NEW.version<>1+coalesce((SELECT max(version) FROM evolution_agent_suites
          WHERE user_id=NEW.user_id AND agent_id=NEW.agent_id),0) THEN
        RAISE EXCEPTION 'invalid agent suite revision' USING ERRCODE='23514';
    END IF;
    -- Compute once at publication. Scheduler scans must not repeatedly
    -- deserialize large private prompts. IDs and grading labels cannot
    -- turn one conversation into an independent validation set.
    -- PG17's built-in Unicode collation uses the Unicode White_Space
    -- property and simple case mapping, as in strings.Fields/ToLower.
    -- The host's LC_CTYPE can otherwise distinguish NBSP and plain space.
    SELECT count(DISTINCT jsonb_build_array(
        lower(btrim(regexp_replace((item->>'prompt') COLLATE pg_catalog.pg_c_utf8,'[[:space:]]+',' ','g'))),
        (SELECT jsonb_agg(lower(btrim(regexp_replace(turn COLLATE pg_catalog.pg_c_utf8,'[[:space:]]+',' ','g'))) ORDER BY pos)
           FROM jsonb_array_elements_text(item->'followups') WITH ORDINALITY AS t(turn,pos))
    ))>=2 INTO NEW.canary_eligible
        FROM jsonb_array_elements(NEW.cases) AS c(item)
        WHERE jsonb_typeof(item->'prompt')='string'
          AND (item->>'prompt') COLLATE pg_catalog.pg_c_utf8 ~ '[^[:space:]]';
    RETURN NEW;
END $$;
CREATE TRIGGER check_agent_suite_version BEFORE INSERT OR UPDATE OR DELETE ON evolution_agent_suites
    FOR EACH ROW EXECUTE FUNCTION lamp_check_agent_suite_version();
CREATE TRIGGER immutable_agent_suites BEFORE TRUNCATE ON evolution_agent_suites
    FOR EACH STATEMENT EXECUTE FUNCTION lamp_check_agent_suite_version();

CREATE FUNCTION lamp_canary_suite_eligible(p_owner uuid,p_agent text,p_version integer)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT FROM evolution_agent_suites
        WHERE user_id=p_owner AND agent_id=p_agent AND version=p_version AND canary_eligible)
$$;

ALTER TABLE evolution_campaigns ADD COLUMN suite_version integer,
    ADD CONSTRAINT campaign_agent_suite FOREIGN KEY(user_id,agent_id,suite_version)
    REFERENCES evolution_agent_suites(user_id,agent_id,version) NOT VALID;

-- Both manual and scheduled admissions run under the Agent definition lock.
-- Existing campaigns keep their original evidence until explicitly retired.
CREATE FUNCTION lamp_pin_campaign_suite() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        SELECT max(version) INTO NEW.suite_version FROM evolution_agent_suites
            WHERE user_id=NEW.user_id AND agent_id=NEW.agent_id;
    ELSIF NEW.suite_version IS DISTINCT FROM OLD.suite_version OR NEW.user_id<>OLD.user_id OR NEW.agent_id<>OLD.agent_id THEN
        RAISE EXCEPTION 'campaign suite pin is immutable' USING ERRCODE='23514';
    END IF;
    IF NEW.suite_version IS NOT NULL AND NEW.status IN ('CANARY_ACTIVE','PROMOTED') AND
       NOT lamp_canary_suite_eligible(NEW.user_id,NEW.agent_id,NEW.suite_version) THEN
        RAISE EXCEPTION 'creator suite requires two distinct conversations' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER pin_campaign_suite BEFORE INSERT OR UPDATE OF user_id,agent_id,suite_version,status ON evolution_campaigns
    FOR EACH ROW EXECUTE FUNCTION lamp_pin_campaign_suite();
UPDATE lamp_schema_version SET version=36 WHERE id=1 AND version=35;
COMMIT;
