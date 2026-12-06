BEGIN;

ALTER TABLE sessions
    ADD COLUMN forked_from_session_id uuid,
    ADD COLUMN fork_profile_kind varchar(32),
    ADD COLUMN fork_point_seq_no bigint NOT NULL DEFAULT 0,
    ADD COLUMN fork_checkpoint_no bigint NOT NULL DEFAULT 0 CHECK(fork_checkpoint_no>=0),
    ADD COLUMN active_head_seq_no bigint,
    ADD COLUMN lineage_revision bigint NOT NULL DEFAULT 0 CHECK(lineage_revision>=0),
    ADD COLUMN tail_start_seq_no bigint NOT NULL DEFAULT 1 CHECK(tail_start_seq_no>=1),
    ADD FOREIGN KEY (dot_id,forked_from_session_id) REFERENCES sessions(dot_id,id),
    ADD CHECK (active_head_seq_no BETWEEN 0 AND last_seq_no),
    ADD CHECK (fork_point_seq_no BETWEEN 0 AND last_seq_no AND
      (forked_from_session_id IS NOT NULL OR fork_point_seq_no=0)),
    ADD CHECK (forked_from_session_id<>id),
    ADD CHECK ((forked_from_session_id IS NULL)=(fork_profile_kind IS NULL) AND
               (fork_profile_kind IS NULL OR fork_profile_kind IN ('PRIMARY_DOT','TASK_SUBSESSION')));
CREATE INDEX session_fork_children ON sessions(dot_id,forked_from_session_id) WHERE forked_from_session_id IS NOT NULL;

CREATE TABLE session_event_segments (
    dot_id uuid NOT NULL,
    view_session_id uuid NOT NULL,
    source_session_id uuid NOT NULL,
    first_seq bigint NOT NULL CHECK(first_seq>0),
    last_seq bigint NOT NULL CHECK(last_seq>=first_seq),
    frozen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(view_session_id,first_seq),
    FOREIGN KEY(dot_id,view_session_id) REFERENCES sessions(dot_id,id),
    FOREIGN KEY(dot_id,source_session_id) REFERENCES sessions(dot_id,id)
);
CREATE TABLE workspace_checkpoints (
    id uuid PRIMARY KEY,
    receipt_no bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    user_id uuid NOT NULL REFERENCES users(id),
    session_id uuid NOT NULL REFERENCES sessions(id),
    seq_no bigint NOT NULL CHECK(seq_no>=0),
    run_id uuid,
    step_no bigint NOT NULL CHECK(step_no>=0),
    target_kind varchar(32) NOT NULL CHECK(target_kind IN ('CLOUD_COMPUTER','CLIENT_EDGE')),
    target_id varchar(256) NOT NULL,
    kind varchar(32) NOT NULL CHECK(kind IN ('STEP','PRE_REWIND_SAFETY')),
    details jsonb NOT NULL DEFAULT '{}',
    manifest_digest varchar(128) NOT NULL,
    files_changed_count integer NOT NULL CHECK(files_changed_count>=0),
    lines_added integer NOT NULL CHECK(lines_added>=0),
    lines_deleted integer NOT NULL CHECK(lines_deleted>=0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(session_id,user_id,id),
    FOREIGN KEY(session_id,run_id) REFERENCES agent_runs(session_id,id)
);
CREATE INDEX checkpoint_lookup ON workspace_checkpoints(session_id,target_kind,target_id,seq_no DESC,created_at DESC);
CREATE TABLE session_timeline_operations (
    operation_id varchar(128) COLLATE "C" NOT NULL,
    session_id uuid NOT NULL REFERENCES sessions(id),
    target_child_session_id uuid,
    user_id uuid NOT NULL REFERENCES users(id),
    request_hash varchar(64) COLLATE "C" NOT NULL,
    state varchar(16) NOT NULL CHECK(state IN ('PENDING','COMPLETED','ABORTED')),
    request_json jsonb NOT NULL,
    result_json jsonb,
    stage varchar(32) NOT NULL,
    safety_checkpoint_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(session_id,operation_id),
    FOREIGN KEY(session_id,user_id,safety_checkpoint_id) REFERENCES workspace_checkpoints(session_id,user_id,id)
);
CREATE UNIQUE INDEX timeline_one_pending ON session_timeline_operations(session_id) WHERE state='PENDING';
CREATE INDEX timeline_owner_pending ON session_timeline_operations(user_id) WHERE state='PENDING';
CREATE UNIQUE INDEX timeline_pending_child ON session_timeline_operations(target_child_session_id) WHERE state='PENDING' AND target_child_session_id IS NOT NULL;
-- Admission and direct canonical event writers share the session lock with
-- coordinated file restores, including scheduler-originated runs.
CREATE FUNCTION lamp_timeline_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM sessions WHERE id=NEW.session_id FOR UPDATE;
    IF EXISTS(SELECT FROM session_timeline_operations WHERE (session_id=NEW.session_id OR target_child_session_id=NEW.session_id) AND state='PENDING') THEN
        RAISE EXCEPTION 'session workspace restore is pending' USING ERRCODE='40001';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER timeline_run_admission BEFORE INSERT ON agent_runs FOR EACH ROW EXECUTE FUNCTION lamp_timeline_guard();
CREATE TRIGGER timeline_event_admission BEFORE INSERT ON session_events FOR EACH ROW EXECUTE FUNCTION lamp_timeline_guard();
CREATE FUNCTION lamp_timeline_archive_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.forked_from_session_id,NEW.fork_point_seq_no,NEW.fork_checkpoint_no,NEW.fork_profile_kind) IS DISTINCT FROM
       ROW(OLD.forked_from_session_id,OLD.fork_point_seq_no,OLD.fork_checkpoint_no,OLD.fork_profile_kind) THEN
        RAISE EXCEPTION 'session fork origin is immutable' USING ERRCODE='23514';
    END IF;
    IF NEW.status<>OLD.status AND EXISTS(SELECT FROM session_timeline_operations WHERE state='PENDING' AND (session_id=NEW.id OR target_child_session_id=NEW.id)) THEN
        RAISE EXCEPTION 'session workspace restore is pending' USING ERRCODE='40001';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER timeline_archive BEFORE UPDATE OF status,forked_from_session_id,fork_point_seq_no,fork_checkpoint_no,fork_profile_kind ON sessions FOR EACH ROW EXECUTE FUNCTION lamp_timeline_archive_guard();

CREATE FUNCTION lamp_mission_bucket(text) RETURNS integer LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT CASE WHEN $1 IN ('WAITING_APPROVAL','WAITING_USER_INPUT') THEN 0
             WHEN $1 IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL') THEN 2 ELSE 1 END
$$;
CREATE INDEX mission_owner_runs ON agent_runs(dot_id,lamp_mission_bucket(status),
 (CASE WHEN lamp_mission_bucket(status)=2 THEN updated_at ELSE created_at END) DESC,id DESC)
 WHERE origin='USER_TURN';
CREATE INDEX mission_checkpoint_run ON workspace_checkpoints(run_id,session_id,seq_no);
ALTER TABLE agent_runs ADD COLUMN observed_tokens bigint NOT NULL DEFAULT 0,
 ADD COLUMN mission_last_usage bigint NOT NULL DEFAULT 0;

-- A provider may emit multiple cumulative usage receipts in a single request.
-- Charge the delta. A separate model.started marks an independently billed attempt.
CREATE FUNCTION lamp_mission_usage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE total bigint;
BEGIN
 IF NEW.event_type='model.started' THEN
  UPDATE agent_runs SET mission_last_usage=0 WHERE id=NEW.run_id;
 ELSE
  total:=coalesce((NEW.data#>>'{usage,InputTokens}')::bigint,0)+coalesce((NEW.data#>>'{usage,OutputTokens}')::bigint,0);
  UPDATE agent_runs SET observed_tokens=observed_tokens+greatest(0,total-mission_last_usage),
   mission_last_usage=greatest(total,mission_last_usage) WHERE id=NEW.run_id;
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER mission_run_usage AFTER INSERT ON run_stream_events FOR EACH ROW
 WHEN (NEW.event_type IN ('model.started','model.usage')) EXECUTE FUNCTION lamp_mission_usage();
WITH numbered AS (
 SELECT run_id, count(*) FILTER (WHERE event_type='model.started') OVER (PARTITION BY run_id ORDER BY seq_no) AS attempt,
 coalesce((data#>>'{usage,InputTokens}')::bigint,0)+coalesce((data#>>'{usage,OutputTokens}')::bigint,0) AS tokens
 FROM run_stream_events WHERE event_type IN ('model.started','model.usage')
), attempts AS (SELECT run_id,attempt,max(tokens) AS n FROM numbered GROUP BY run_id,attempt),
totals AS (SELECT DISTINCT ON(run_id) run_id,sum(n) OVER(PARTITION BY run_id) AS total,n AS last_usage
 FROM attempts ORDER BY run_id,attempt DESC)
UPDATE agent_runs SET observed_tokens=totals.total,mission_last_usage=totals.last_usage FROM totals WHERE agent_runs.id=totals.run_id;

COMMIT;
