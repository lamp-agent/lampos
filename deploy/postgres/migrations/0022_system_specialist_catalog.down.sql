BEGIN;
SET LOCAL lock_timeout = '5s';
DROP TRIGGER enroll_canary_run ON agent_runs;
DROP FUNCTION lamp_enroll_canary_run();
DROP TABLE evolution_canary_enrollments;
-- A live specialist session cannot be represented by the previous schema.
-- Foreign keys abort this migration if any deployment still references it.
DROP TRIGGER guard_specialist_pin ON sessions;
DROP FUNCTION lamp_guard_specialist_pin();
ALTER TABLE sessions DROP COLUMN specialist_version;
DROP TRIGGER record_platform_release ON agent_definitions;
DROP FUNCTION lamp_record_platform_release();
DROP TABLE platform_agent_releases;
DELETE FROM agent_versions WHERE agent_id LIKE 'sys.%';
DELETE FROM agent_definitions WHERE visibility='PUBLIC_PLATFORM';
SET CONSTRAINTS ALL IMMEDIATE;
ALTER TABLE agent_versions DROP COLUMN delegation_contract, DROP COLUMN specialist_badge;
CREATE OR REPLACE FUNCTION lamp_protect_agent_blueprint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (to_jsonb(OLD)-'lifecycle_state'-'rolled_back') IS DISTINCT FROM (to_jsonb(NEW)-'lifecycle_state'-'rolled_back')
    AND NOT EXISTS (SELECT FROM agent_definitions WHERE id=OLD.agent_id AND owner_user_id=lamp_erasing_owner()) THEN
   RAISE EXCEPTION 'agent version content is immutable' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END;
$$;
ALTER TABLE agent_definitions
 DROP CONSTRAINT specialist_visibility, DROP CONSTRAINT specialist_owner, DROP CONSTRAINT specialist_namespace,
 ADD CONSTRAINT agent_definitions_visibility_check CHECK (visibility IN ('SYSTEM','PUBLIC','PRIVATE')),
 ADD CONSTRAINT agent_definitions_id_check CHECK (id ~ '^[a-z][a-z0-9]*(-[a-z0-9]+)*$' AND id !~ '^(aux|con|nul|prn|(com|lpt)[0-9])$'),
 ADD CONSTRAINT agent_definitions_check CHECK ((visibility='SYSTEM') = (owner_user_id IS NULL));
COMMIT;
