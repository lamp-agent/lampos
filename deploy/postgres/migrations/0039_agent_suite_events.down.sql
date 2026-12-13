BEGIN;
SET LOCAL lock_timeout = '5s';
-- Downgrade runs during a write freeze. Fence a late publisher, subscription
-- or briefing before checking for data that older workers cannot interpret.
LOCK TABLE evolution_agent_suites, triggers, agent_runs IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=39) THEN
        RAISE EXCEPTION 'migration 0039 rollback requires schema version 39';
    END IF;
    IF EXISTS (SELECT FROM evolution_agent_suites s, jsonb_array_elements(s.cases) AS c(item)
               WHERE nullif(item->>'event_payload','') IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback cannot preserve event evaluation cases';
    END IF;
    IF EXISTS (SELECT FROM triggers t JOIN tenant_apps a ON t.tenant_id='app.'||a.id
               WHERE a.developer_managed AND t.status='ACTIVE') THEN
        RAISE EXCEPTION 'cancel managed event triggers before rollback';
    END IF;
    IF EXISTS (SELECT FROM agent_runs r
               WHERE r.status NOT IN ('CANCELED','COMPLETED','COMPLETED_SUPPRESSED','FAILED','QUARANTINED_POISON_PILL')
                 AND (r.checkpoint @> '{"checkpoint_version":2}' OR r.input @> '{"analysis_only":true}')) THEN
        RAISE EXCEPTION 'finish or cancel managed briefings before rollback';
    END IF;
END $$;

-- Restore the original 0036 grouping without rewriting published suites.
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
DROP FUNCTION lamp_suite_inputs_distinct(jsonb);
UPDATE lamp_schema_version SET version=38 WHERE id=1 AND version=39;
COMMIT;
