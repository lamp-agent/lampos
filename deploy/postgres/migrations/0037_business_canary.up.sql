BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=36) THEN
        RAISE EXCEPTION 'migration 0037 requires schema version 36';
    END IF;
END $$;

-- A campaign has one immutable audience. A replacement app cannot inherit
-- the former app's votes, room assignments or approval.
ALTER TABLE evolution_campaigns ADD COLUMN business_app_id text,
    ADD COLUMN business_feedback_count integer NOT NULL DEFAULT 0,
    ADD CONSTRAINT campaign_business_feedback CHECK (business_feedback_count=0 OR
        (business_feedback_count BETWEEN 1 AND 64 AND business_app_id IS NOT NULL AND suite_version IS NOT NULL)) NOT VALID;
CREATE INDEX evolution_business_feedback_time ON evolution_campaigns(agent_id,business_app_id,created_at DESC)
    WHERE business_feedback_count>0;
ALTER TABLE evolution_canary_enrollments ADD COLUMN business_app_id text;
CREATE FUNCTION lamp_pin_business_audience() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        NEW.business_app_id:=NULL;
        IF NEW.suite_version IS NOT NULL AND lamp_canary_suite_eligible(NEW.user_id,NEW.agent_id,NEW.suite_version) THEN
            SELECT a.id INTO NEW.business_app_id FROM tenant_apps a
            WHERE a.developer_managed AND a.developer_canary_enabled AND a.status='ACTIVE'
              AND a.developer_agent_id=NEW.agent_id AND a.developer_user_id=NEW.user_id
              AND lamp_business_canary_authorized(a.id,NEW.agent_id,NEW.user_id);
        END IF;
    ELSIF NEW.business_app_id IS DISTINCT FROM OLD.business_app_id
        OR NEW.business_feedback_count<>OLD.business_feedback_count THEN
        RAISE EXCEPTION 'immutable campaign audience' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
-- Alphabetically after pin_campaign_suite.
CREATE TRIGGER pin_campaign_target BEFORE INSERT OR UPDATE OF business_app_id,business_feedback_count ON evolution_campaigns
    FOR EACH ROW EXECUTE FUNCTION lamp_pin_business_audience();

-- The old personal routing trigger runs first. Never expose a business
-- experiment to personal sessions, even the author's own trial tasks.
CREATE FUNCTION lamp_pin_business_session() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE audience text; base integer; candidate integer; subject_text text; pct integer;
BEGIN
    SELECT c.business_app_id,c.baseline_version,c.winner,
           coalesce((a.evolution_policy->>'canary_traffic_pct')::int,10)
      INTO audience,base,candidate,pct
      FROM evolution_campaigns c JOIN agent_definitions a ON a.id=c.agent_id AND a.owner_user_id=c.user_id
      JOIN agent_versions v ON v.agent_id=c.agent_id AND v.version=c.winner
      WHERE c.agent_id=NEW.agent_id AND c.status='CANARY_ACTIVE' AND c.business_app_id IS NOT NULL
        AND c.suite_version IS NOT NULL AND v.lifecycle_state='CANARY' AND NOT v.rolled_back
        AND v.parent_version=c.baseline_version AND c.baseline_version=a.latest_version
        AND a.evolution_policy->>'enabled'='true';
    IF NEW.app_id IS NULL THEN
        IF NEW.evolution_version=candidate THEN NEW.evolution_version:=base; END IF;
        RETURN NEW;
    END IF;
    NEW.evolution_version:=NULL;
    IF audience IS DISTINCT FROM NEW.app_id OR NEW.external_session_key IS NULL
       OR NEW.parent_session_id IS NOT NULL OR NEW.delegation_ceiling IS NOT NULL
       OR NEW.forked_from_session_id IS NOT NULL OR NEW.kind<>'TASK_SUBSESSION' THEN RETURN NEW; END IF;
    SELECT u.subject INTO subject_text FROM dots d JOIN users u ON u.id=d.user_id
      JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=NEW.agent_id AND b.enabled
      JOIN agent_definitions a ON a.id=b.agent_id
      WHERE d.id=NEW.dot_id AND u.tenant_id=sha256(convert_to('app.'||audience,'UTF8'))
        AND u.traffic_class='LIVE' AND NOT u.erasing
        AND lamp_business_canary_authorized(audience,a.id,a.owner_user_id);
    IF NOT FOUND THEN RETURN NEW; END IF;
    NEW.evolution_version:=base;
    IF (('x'||substr(encode(sha256(convert_to(subject_text,'UTF8')||decode('00','hex')||
         convert_to(NEW.id::text,'UTF8')),'hex'),1,8))::bit(32)::bigint)%100<pct THEN
        NEW.evolution_version:=candidate;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER pin_session_business BEFORE INSERT ON sessions FOR EACH ROW
    WHEN (NEW.app_id IS NOT NULL OR NEW.evolution_version IS NOT NULL)
    EXECUTE FUNCTION lamp_pin_business_session();

-- The personal enrollment hook predates audience-scoped campaigns. Keep its
-- receipts out of business cohorts, including the author's ordinary turns.
CREATE FUNCTION lamp_guard_enrollment_audience() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM evolution_campaigns WHERE id=NEW.campaign_id
               AND business_app_id IS DISTINCT FROM NEW.business_app_id) THEN RETURN NULL; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_enrollment_audience BEFORE INSERT ON evolution_canary_enrollments
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_enrollment_audience();

-- Both store and registry must resolve the same behavior on every recheck.
CREATE FUNCTION lamp_business_session_authorized(p_session uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
        JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id AND b.enabled
        JOIN agent_definitions a ON a.id=s.agent_id
        WHERE s.id=p_session AND s.app_id IS NOT NULL AND s.external_session_key IS NOT NULL
          AND s.traffic_class='LIVE' AND u.traffic_class='LIVE' AND NOT u.erasing
          AND s.kind='TASK_SUBSESSION' AND s.forked_from_session_id IS NULL
          AND s.parent_session_id IS NULL AND s.delegation_ceiling IS NULL
          AND u.tenant_id=sha256(convert_to('app.'||s.app_id,'UTF8'))
          AND a.evolution_policy->>'enabled'='true'
          AND a.evolution_policy->>'mode' IN ('AUTO_CANARY','SUGGEST_ONLY')
          AND lamp_business_canary_authorized(s.app_id,s.agent_id,a.owner_user_id)
    )
$$;

-- Capture consent and the actually admitted revision before execution. Never
-- backfill votes from runs admitted before opt-in or from bot-generated turns.
CREATE TABLE evolution_business_runs (
    run_id uuid PRIMARY KEY REFERENCES agent_runs(id) ON DELETE CASCADE,
    business_app_id text NOT NULL,
    agent_version integer NOT NULL CHECK (agent_version>0),
    negative_at timestamptz,
    consumed_at timestamptz
);
CREATE INDEX evolution_business_pending ON evolution_business_runs(business_app_id,agent_version,negative_at,run_id)
    WHERE negative_at IS NOT NULL AND consumed_at IS NULL;
CREATE FUNCTION lamp_enroll_business_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE app text; agent text;
BEGIN
    SELECT s.app_id,s.agent_id INTO app,agent FROM sessions s
      JOIN dots d ON d.id=s.dot_id AND d.user_id=NEW.user_id
      JOIN session_events e ON e.session_id=s.id AND e.seq_no=NEW.origin_event_seq
      WHERE s.id=NEW.session_id AND s.dot_id=NEW.dot_id AND s.app_id IS NOT NULL
        AND NEW.tenant_subject=convert_to('app.'||s.app_id,'UTF8')
        AND e.external_message_id=NEW.trigger_external_message_id AND e.role='user'
        AND e.participant->>'actor_type'='HUMAN' AND e.bot_hop_count=0
        AND lamp_business_session_authorized(s.id);
    IF NOT FOUND THEN RETURN NULL; END IF;
    INSERT INTO evolution_business_runs(run_id,business_app_id,agent_version)
      VALUES(NEW.id,app,NEW.agent_version);
    -- Existing, unassigned rooms keep their current behavior on first use.
    -- Also recover a baseline assignment if the previous canary rolled back.
    UPDATE sessions s SET evolution_version=c.baseline_version FROM evolution_campaigns c
      WHERE s.id=NEW.session_id AND c.agent_id=agent AND c.business_app_id=app
        AND c.status='CANARY_ACTIVE' AND c.baseline_version=NEW.agent_version
        AND (s.evolution_version IS NULL OR EXISTS (SELECT FROM agent_versions old_pin
           WHERE old_pin.agent_id=agent AND old_pin.version=s.evolution_version AND old_pin.rolled_back));
    INSERT INTO evolution_canary_enrollments(run_id,campaign_id,agent_version,business_app_id)
      SELECT NEW.id,c.id,NEW.agent_version,app FROM evolution_campaigns c
      JOIN sessions s ON s.id=NEW.session_id
      WHERE c.agent_id=agent AND c.business_app_id=app AND c.status='CANARY_ACTIVE'
        AND c.suite_version IS NOT NULL AND NEW.agent_version IN (c.baseline_version,c.winner)
        AND NEW.agent_version=s.evolution_version;
    RETURN NULL;
END $$;
CREATE TRIGGER enroll_business_run AFTER INSERT ON agent_runs FOR EACH ROW
    WHEN (NEW.origin='USER_TURN' AND NEW.run_kind='TURN' AND NEW.traffic_class='LIVE'
        AND NEW.trigger_external_message_id IS NOT NULL AND NEW.bot_hop_count=0 AND NEW.agent_version>0)
    EXECUTE FUNCTION lamp_enroll_business_run();

CREATE FUNCTION lamp_observe_business_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE target uuid;
BEGIN
    IF TG_ARGV[0]='RUN_FINISHED' THEN target:=NEW.id; ELSE target:=NEW.run_id; END IF;
    INSERT INTO evolution_observation_inbox(kind,run_id,session_id,user_id,agent_id,agent_version)
       SELECT TG_ARGV[0],r.id,r.session_id,r.user_id,s.agent_id,b.agent_version
       FROM evolution_business_runs b JOIN agent_runs r ON r.id=b.run_id
       JOIN sessions s ON s.id=r.session_id AND s.app_id=b.business_app_id
       WHERE r.id=target AND r.agent_version=b.agent_version
         AND coalesce(r.checkpoint->>'agent_version',b.agent_version::text)=b.agent_version::text
         AND lamp_business_session_authorized(s.id);
    IF FOUND THEN PERFORM pg_notify('lamp_evolution_observe',''); END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER observe_business_turn AFTER UPDATE OF status ON agent_runs FOR EACH ROW
    WHEN (NEW.trigger_external_message_id IS NOT NULL AND NEW.status<>OLD.status
        AND NEW.status IN ('COMPLETED','FAILED','QUARANTINED_POISON_PILL'))
    EXECUTE FUNCTION lamp_observe_business_run('RUN_FINISHED');
CREATE TRIGGER observe_business_feedback AFTER INSERT ON run_stream_events FOR EACH ROW
    WHEN (NEW.event_type='agent.feedback.negative') EXECUTE FUNCTION lamp_observe_business_run('FEEDBACK');
UPDATE lamp_schema_version SET version=37 WHERE id=1 AND version=36;
COMMIT;
