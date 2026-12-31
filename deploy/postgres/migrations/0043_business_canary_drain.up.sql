BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=42 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0043 requires schema version 42';
    END IF;
END $$;

ALTER TABLE evolution_campaigns ADD COLUMN enrollment_closed_at timestamptz;
CREATE UNIQUE INDEX evolution_closed_winner ON evolution_campaigns(agent_id,business_app_id,winner)
    WHERE enrollment_closed_at IS NOT NULL;

-- A displaced turn runs the baseline while its room retains a candidate pin.
-- A pre-0043 worker cannot advance the matching lease epoch. This also fences
-- takeover after the first worker has already checkpointed the baseline.
ALTER TABLE agent_runs ADD COLUMN canary_baseline_epoch bigint,
    ADD CONSTRAINT canary_baseline_claim CHECK (canary_baseline_epoch IS NULL OR
       (canary_baseline_epoch>=0 AND (status<>'RUNNING' OR canary_baseline_epoch=lease_epoch))) NOT VALID;

-- The definition lock serializes admission with the watchdog. Preserve room
-- pins for receipt verification and keep existing turns on their version.
-- At execution the foreground row follows the same ordering as ClaimRun.
CREATE FUNCTION lamp_business_pin(p_session uuid,p_agent text,p_app text,p_pin integer,p_admitting boolean)
RETURNS integer LANGUAGE plpgsql STABLE STRICT AS $$
DECLARE base integer; phase text; displaced boolean;
BEGIN
    SELECT c.baseline_version,c.status INTO base,phase FROM evolution_campaigns c
      WHERE c.agent_id=p_agent AND c.business_app_id=p_app AND c.winner=p_pin
        AND c.enrollment_closed_at IS NOT NULL AND c.status IN ('CANARY_ACTIVE','PROMOTED');
    IF NOT FOUND THEN RETURN p_pin; END IF;
    IF NOT p_admitting THEN
        SELECT r.canary_baseline_epoch IS NOT NULL INTO displaced FROM agent_runs r
          WHERE r.session_id=p_session AND r.run_kind='TURN'
            AND r.status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')
            AND NOT EXISTS (SELECT FROM session_turn_queue q WHERE q.id=r.id AND q.status='PENDING')
          ORDER BY (r.status<>'RUNNING'),r.enqueue_no LIMIT 1;
        IF FOUND THEN RETURN CASE WHEN displaced THEN base ELSE p_pin END; END IF;
    END IF;
    RETURN CASE WHEN phase='CANARY_ACTIVE' THEN base ELSE p_pin END;
END $$;

-- Runs after pin_session_business. A room first opened during reconciliation
-- can keep its baseline assignment even after promotion.
CREATE FUNCTION lamp_pin_draining_room() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.evolution_version:=lamp_business_pin(NEW.id,NEW.agent_id,NEW.app_id,NEW.evolution_version,true);
    RETURN NEW;
END $$;
CREATE TRIGGER pin_session_drain BEFORE INSERT ON sessions FOR EACH ROW
    WHEN (NEW.app_id IS NOT NULL AND NEW.evolution_version IS NOT NULL)
    EXECUTE FUNCTION lamp_pin_draining_room();

-- An old runtime may still present a candidate grant. Do not silently reuse
-- that grant for a different version. The scheduler admits with version zero.
CREATE FUNCTION lamp_route_draining_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE base integer;
BEGIN
    SELECT c.baseline_version INTO base FROM sessions s
      JOIN evolution_campaigns c ON c.agent_id=s.agent_id AND c.business_app_id=s.app_id
        AND c.winner=s.evolution_version
      WHERE s.id=NEW.session_id AND s.dot_id=NEW.dot_id AND c.status='CANARY_ACTIVE'
        AND c.enrollment_closed_at IS NOT NULL;
    IF FOUND THEN
        IF NEW.agent_version NOT IN (0,base) THEN
            RAISE EXCEPTION 'business canary admission changed' USING ERRCODE='40001';
        END IF;
        NEW.agent_version:=base;
        NEW.canary_baseline_epoch:=0;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER route_draining_turn BEFORE INSERT ON agent_runs FOR EACH ROW
    WHEN (NEW.run_kind='TURN' AND NEW.traffic_class='LIVE' AND substr(NEW.tenant_subject,1,4)='app.'::bytea)
    EXECUTE FUNCTION lamp_route_draining_turn();

-- Enforce one cutoff across interactive admissions and the scheduler, even
-- while previous binaries still insert receipts. Existing rows remain writable.
CREATE FUNCTION lamp_guard_closed_enrollment() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM evolution_campaigns c WHERE c.id=NEW.campaign_id
               AND c.enrollment_closed_at IS NOT NULL) THEN RETURN NULL; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_closed_enrollment BEFORE INSERT ON evolution_canary_enrollments FOR EACH ROW
    WHEN (NEW.business_app_id IS NOT NULL) EXECUTE FUNCTION lamp_guard_closed_enrollment();
CREATE TRIGGER guard_closed_briefing BEFORE INSERT ON evolution_briefing_reviews FOR EACH ROW
    WHEN (NEW.campaign_id IS NOT NULL) EXECUTE FUNCTION lamp_guard_closed_enrollment();

CREATE FUNCTION lamp_trial_deadline(started timestamptz,closed timestamptz,days integer)
RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN days>0 THEN started+days*interval '24 hours' ELSE closed+interval '24 hours' END
$$;
-- Older watchdogs do not know the default reconciliation deadline. Abort a
-- late promotion, including the version switch, so a current watcher rolls back.
CREATE FUNCTION lamp_guard_drain_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF clock_timestamp()>=lamp_trial_deadline(OLD.canary_started_at,OLD.enrollment_closed_at,
                                             (OLD.policy->>'max_canary_days')::integer) THEN
        RAISE EXCEPTION 'business canary deadline elapsed' USING ERRCODE='40001';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_drain_deadline BEFORE UPDATE OF status ON evolution_campaigns FOR EACH ROW
    WHEN (OLD.status='CANARY_ACTIVE' AND OLD.enrollment_closed_at IS NOT NULL AND NEW.status='PROMOTED')
    EXECUTE FUNCTION lamp_guard_drain_deadline();

ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 42;
UPDATE lamp_schema_version SET version=43,min_binary_version=42 WHERE id=1 AND version=42;
COMMIT;
