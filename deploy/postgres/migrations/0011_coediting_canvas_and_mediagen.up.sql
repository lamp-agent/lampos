BEGIN;

ALTER TABLE artifacts ADD CONSTRAINT media_artifact_session UNIQUE(session_id,id);
CREATE TABLE media_generation_receipts (
    session_id uuid NOT NULL,
    operation_hash char(64) COLLATE "C" NOT NULL,
    request_hash char(64) COLLATE "C" NOT NULL,
    artifact_id uuid NOT NULL,
    PRIMARY KEY(session_id,operation_hash),
    FOREIGN KEY(session_id,artifact_id) REFERENCES artifacts(session_id,id)
);
CREATE TABLE canvas_documents (
 id uuid PRIMARY KEY, user_id uuid NOT NULL REFERENCES users(id), dot_id uuid NOT NULL,
 agent_id text NOT NULL, session_id uuid NOT NULL, title varchar(255) NOT NULL,
 kind varchar(16) NOT NULL CHECK(kind IN ('markdown','code','html','mermaid','svg')), language varchar(64) NOT NULL,
 content text NOT NULL, current_revision integer NOT NULL DEFAULT 1 CHECK(current_revision>0),
 updated_by varchar(8) NOT NULL CHECK(updated_by IN ('USER','AGENT')), created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL,
 UNIQUE(dot_id,id), FOREIGN KEY(dot_id,session_id) REFERENCES sessions(dot_id,id),
 FOREIGN KEY(agent_id) REFERENCES agent_definitions(id)
);
CREATE TABLE canvas_revisions (
 canvas_id uuid NOT NULL, revision integer NOT NULL CHECK(revision>0), dot_id uuid NOT NULL, session_id uuid NOT NULL,
 seq_no bigint NOT NULL, operation_id varchar(128) NOT NULL, request_hash char(64) NOT NULL,
 author_type varchar(8) NOT NULL CHECK(author_type IN ('USER','AGENT')), author_id varchar(255) NOT NULL,
 patch_summary varchar(512) NOT NULL, hunks_json jsonb NOT NULL, content_snapshot text NOT NULL, created_at timestamptz NOT NULL,
 PRIMARY KEY(canvas_id,revision), UNIQUE(session_id,operation_id), UNIQUE(session_id,seq_no),
 FOREIGN KEY(dot_id,canvas_id) REFERENCES canvas_documents(dot_id,id),
 FOREIGN KEY(dot_id,session_id) REFERENCES sessions(dot_id,id), FOREIGN KEY(session_id,seq_no) REFERENCES session_events(session_id,seq_no)
);
CREATE INDEX canvas_revision_view ON canvas_revisions(canvas_id,session_id,seq_no);
ALTER TABLE run_stream_events ALTER COLUMN run_id DROP NOT NULL,
 ADD CONSTRAINT canvas_owner_stream_event CHECK(run_id IS NOT NULL OR event_type IN ('agent.canvas.created','agent.canvas.user_updated'));
CREATE TRIGGER canvas_revisions_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON canvas_revisions FOR EACH STATEMENT EXECUTE FUNCTION lamp_reject_event_mutation();
ALTER TABLE artifacts ADD COLUMN width integer NOT NULL DEFAULT 0, ADD COLUMN height integer NOT NULL DEFAULT 0, ADD COLUMN duration_ms bigint NOT NULL DEFAULT 0, ADD CONSTRAINT artifact_media_metadata CHECK (width>=0 AND height>=0 AND duration_ms>=0 AND (width=0)=(height=0));
ALTER TABLE steer_inbox ADD COLUMN canvas_selection jsonb;
CREATE TABLE pending_media_jobs (
 operation_key text PRIMARY KEY CHECK(length(operation_key)=64), run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
 session_id uuid NOT NULL REFERENCES sessions(id), tenant_subject text NOT NULL, user_subject text NOT NULL, agent_id text NOT NULL,
 agent_version integer NOT NULL CHECK(agent_version>0), tool_call_id text NOT NULL, step_no integer NOT NULL CHECK(step_no>0),
 provider_route text NOT NULL, provider_job_id text NOT NULL, state text NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','DONE','CANCELED')),
 next_poll_at timestamptz NOT NULL DEFAULT now(), poll_token uuid, poll_until timestamptz, attempts integer NOT NULL DEFAULT 0,
 result jsonb, created_at timestamptz NOT NULL DEFAULT now(), UNIQUE(run_id,step_no,tool_call_id),
 FOREIGN KEY(session_id,run_id) REFERENCES agent_runs(session_id,id)
);
CREATE INDEX media_jobs_due ON pending_media_jobs(next_poll_at,operation_key) WHERE state='PENDING';
CREATE FUNCTION lamp_cancel_media_jobs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 UPDATE pending_media_jobs SET state='CANCELED',poll_token=NULL,poll_until=NULL WHERE run_id=NEW.id AND state='PENDING';
 RETURN NEW;
END $$;
CREATE TRIGGER cancel_media_jobs AFTER UPDATE OF status ON agent_runs FOR EACH ROW
 WHEN (OLD.status='WAITING_REMOTE_JOB' AND NEW.status IN ('CANCELED','FAILED','QUARANTINED_POISON_PILL')) EXECUTE FUNCTION lamp_cancel_media_jobs();
UPDATE agent_versions v SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',(SELECT jsonb_agg(DISTINCT name ORDER BY name) FROM jsonb_array_elements_text((v.tool_policy->'allowed_tools')||'["canvas_create","canvas_patch","canvas_read","generate_media"]'::jsonb) AS t(name)))
 WHERE version=1 AND agent_id='dot-default' AND EXISTS(SELECT 1 FROM agent_definitions d WHERE d.id=v.agent_id AND d.visibility='SYSTEM');

COMMIT;
