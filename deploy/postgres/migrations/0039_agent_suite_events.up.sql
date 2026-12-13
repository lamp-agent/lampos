BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE evolution_agent_suites IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=38) THEN
        RAISE EXCEPTION 'migration 0039 requires schema version 38';
    END IF;
END $$;

-- Match AgentSuiteCase.ConversationKey at publication. The API has already
-- canonicalized each event into a JSON object string. Keep it separate from
-- turns and preserve its exact case, number spelling and internal whitespace.
-- Existing suites have no events and their immutable eligibility is unchanged.
CREATE FUNCTION lamp_suite_inputs_distinct(p_cases jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT count(DISTINCT jsonb_build_array(
        lower(btrim(regexp_replace((item->>'prompt') COLLATE pg_catalog.pg_c_utf8,'[[:space:]]+',' ','g'))),
        (SELECT jsonb_agg(lower(btrim(regexp_replace(turn COLLATE pg_catalog.pg_c_utf8,'[[:space:]]+',' ','g'))) ORDER BY pos)
           FROM jsonb_array_elements_text(item->'followups') WITH ORDINALITY AS t(turn,pos)),
        nullif(item->>'event_payload','')
    ))>=2
        FROM jsonb_array_elements(p_cases) AS c(item)
        WHERE jsonb_typeof(item->'prompt')='string'
          AND (item->>'prompt') COLLATE pg_catalog.pg_c_utf8 ~ '[^[:space:]]';
$$;

CREATE OR REPLACE FUNCTION lamp_check_agent_suite_version() RETURNS trigger LANGUAGE plpgsql AS $$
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
    NEW.canary_eligible := lamp_suite_inputs_distinct(NEW.cases);
    RETURN NEW;
END $$;
UPDATE lamp_schema_version SET version=39 WHERE id=1 AND version=38;
COMMIT;
