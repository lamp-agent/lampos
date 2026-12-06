BEGIN;
SET LOCAL lock_timeout = '5s';

-- Platform specialists have no user foreign key. The namespace and visibility
-- imply each other, so a private definition can never shadow an official ID.
ALTER TABLE agent_definitions
 DROP CONSTRAINT agent_definitions_visibility_check,
 DROP CONSTRAINT agent_definitions_id_check,
 DROP CONSTRAINT agent_definitions_check,
 ADD CONSTRAINT specialist_visibility CHECK (visibility IN ('SYSTEM','PUBLIC','PRIVATE','PUBLIC_PLATFORM')),
 ADD CONSTRAINT specialist_owner CHECK ((visibility IN ('SYSTEM','PUBLIC_PLATFORM'))=(owner_user_id IS NULL)),
 ADD CONSTRAINT specialist_namespace CHECK (
  CASE WHEN visibility='PUBLIC_PLATFORM' THEN archetype='TASK_SPECIALIST' AND substring(id from 5) !~ '^(aux|con|nul|prn|(com|lpt)[0-9])$' AND id ~ '^sys[.][a-z][a-z0-9]*(-[a-z0-9]+)*$'
  ELSE id ~ '^[a-z][a-z0-9]*(-[a-z0-9]+)*$' AND id !~ '^(aux|con|nul|prn|(com|lpt)[0-9])$' END);

ALTER TABLE agent_versions
 ADD COLUMN delegation_contract jsonb,
 ADD COLUMN specialist_badge jsonb,
 ADD CONSTRAINT delegation_contract_object CHECK (
    (delegation_contract IS NULL AND agent_id NOT LIKE 'sys.%')
    OR (delegation_contract IS NOT NULL AND jsonb_typeof(delegation_contract)='object')),
 ADD CONSTRAINT specialist_badge_object CHECK (
    specialist_badge IS NULL OR (agent_id LIKE 'sys.%' AND jsonb_typeof(specialist_badge)='object'));

-- Preserve the immutable blueprint. A passing campaign may attach evidence
-- only once, in the transaction that promotes its previously private candidate.
CREATE OR REPLACE FUNCTION lamp_protect_agent_blueprint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF ((to_jsonb(OLD)-'lifecycle_state'-'rolled_back'-'specialist_badge') IS DISTINCT FROM
    (to_jsonb(NEW)-'lifecycle_state'-'rolled_back'-'specialist_badge') AND NOT EXISTS (
      SELECT FROM agent_definitions d WHERE d.id=OLD.agent_id AND d.owner_user_id=lamp_erasing_owner()
       AND NEW.agent_id=OLD.agent_id AND NEW.version=OLD.version))
 OR (OLD.specialist_badge IS DISTINCT FROM NEW.specialist_badge AND NOT (
    OLD.agent_id LIKE 'sys.%' AND OLD.lifecycle_state='CANDIDATE' AND NEW.lifecycle_state='ACTIVE'
    AND OLD.specialist_badge IS NULL AND NEW.specialist_badge IS NOT NULL)) THEN
   RAISE EXCEPTION 'agent version content is immutable' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END;
$$;

CREATE TABLE platform_agent_releases (
 agent_id varchar(64) COLLATE "C" NOT NULL REFERENCES agent_definitions(id) ON DELETE CASCADE,
 version integer NOT NULL CHECK (version>0),
 PRIMARY KEY(agent_id,version),
 FOREIGN KEY(agent_id,version) REFERENCES agent_versions(agent_id,version) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
);
CREATE FUNCTION lamp_record_platform_release() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO platform_agent_releases(agent_id,version) VALUES(NEW.id,NEW.latest_version) ON CONFLICT DO NOTHING;
 RETURN NEW;
END;
$$;
CREATE TRIGGER record_platform_release AFTER INSERT OR UPDATE OF latest_version ON agent_definitions
 FOR EACH ROW WHEN (NEW.visibility='PUBLIC_PLATFORM') EXECUTE FUNCTION lamp_record_platform_release();

ALTER TABLE sessions ADD COLUMN specialist_version integer NOT NULL DEFAULT 0;
CREATE FUNCTION lamp_guard_specialist_pin() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' AND OLD.specialist_version IS DISTINCT FROM NEW.specialist_version THEN
   RAISE EXCEPTION 'specialist pin is immutable' USING ERRCODE='23514';
 END IF;
 IF NEW.specialist_version<>0 AND (NEW.agent_id NOT LIKE 'sys.%' OR NOT EXISTS(
   SELECT 1 FROM agent_versions WHERE agent_id=NEW.agent_id AND version=NEW.specialist_version
    AND lifecycle_state IN ('ACTIVE','ARCHIVED') AND NOT rolled_back AND EXISTS(SELECT 1 FROM platform_agent_releases pr WHERE pr.agent_id=NEW.agent_id AND pr.version=NEW.specialist_version))) THEN
   RAISE EXCEPTION 'unpublished specialist pin' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END;
$$;
CREATE TRIGGER guard_specialist_pin BEFORE INSERT OR UPDATE OF specialist_version ON sessions
 FOR EACH ROW EXECUTE FUNCTION lamp_guard_specialist_pin();
-- The experiment observed at admission remains attached to this run even if
-- its outcome is projected late or the PostgreSQL host adjusts its clock.
CREATE TABLE evolution_canary_enrollments (
 run_id uuid PRIMARY KEY REFERENCES agent_runs(id) ON DELETE CASCADE,
 campaign_id uuid NOT NULL REFERENCES evolution_campaigns(id) ON DELETE CASCADE,
 agent_version integer NOT NULL CHECK (agent_version>0)
);
CREATE INDEX evolution_enrolled_campaign ON evolution_canary_enrollments(campaign_id,agent_version,run_id);

CREATE FUNCTION lamp_enroll_canary_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE target text; revision integer;
BEGIN
 -- Ordinary personal turns pay one session primary-key lookup. Background
 -- work bypasses the trigger and only active cohorts allocate a receipt.
 SELECT s.agent_id,s.evolution_version INTO target,revision FROM sessions s
 WHERE s.id=NEW.session_id AND s.dot_id=NEW.dot_id AND s.evolution_version IS NOT NULL
 AND s.app_id IS NULL AND s.parent_session_id IS NULL AND s.delegation_ceiling IS NULL AND s.topology='DIRECT';
 IF NOT FOUND THEN RETURN NULL; END IF;
 INSERT INTO evolution_canary_enrollments(run_id,campaign_id,agent_version)
 SELECT NEW.id,c.id,revision FROM evolution_campaigns c
 JOIN agent_definitions d ON d.id=c.agent_id AND d.owner_user_id=c.user_id AND d.latest_version=c.baseline_version
 JOIN users creator ON creator.id=c.user_id
 JOIN users member ON member.id=NEW.user_id AND member.tenant_id=creator.tenant_id
 JOIN user_agent_bindings b ON b.user_id=member.id AND b.agent_id=c.agent_id AND b.enabled
 WHERE c.status='CANARY_ACTIVE' AND c.agent_id=target AND revision IN (c.baseline_version,c.winner)
 AND d.status='ACTIVE' AND d.evolution_policy->>'enabled'='true'
 AND (d.visibility='PUBLIC' OR (d.visibility='PRIVATE' AND d.owner_user_id=member.id));
 RETURN NULL;
END $$;
CREATE TRIGGER enroll_canary_run AFTER INSERT ON agent_runs FOR EACH ROW
 WHEN (NEW.origin='USER_TURN' AND NEW.run_kind='TURN') EXECUTE FUNCTION lamp_enroll_canary_run();

COMMIT;
