BEGIN;

LOCK TABLE session_events IN SHARE ROW EXCLUSIVE MODE;
-- Calls have no agent_run. They allocate from the same session cursor as run
-- events and reference the immutable transcript rather than duplicating it.
CREATE TABLE call_stream_events (
    session_id uuid NOT NULL REFERENCES sessions,
    seq_no bigint NOT NULL CHECK (seq_no > 0),
    event_id uuid NOT NULL UNIQUE,
    PRIMARY KEY (session_id,seq_no),
    FOREIGN KEY (session_id,event_id) REFERENCES session_events(session_id,id)
        DEFERRABLE INITIALLY DEFERRED
);

-- The canonical receipt retains its original cursor across a schema downgrade.
-- Historical pre-timeline turns had no cursor and require no notification.
INSERT INTO call_stream_events(session_id,seq_no,event_id)
SELECT session_id,(call_metadata->>'lamp_call_stream_seq_v5')::bigint,id
FROM session_events
WHERE modality IN ('AUDIO_CALL','VIDEO_CALL') AND role IN ('user','assistant')
    AND jsonb_typeof(call_metadata->'lamp_call_stream_seq_v5')='number';

CREATE FUNCTION lamp_publish_call_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cursor_no bigint;
BEGIN
    INSERT INTO session_stream_heads(session_id,last_seq) VALUES (NEW.session_id,1)
    ON CONFLICT(session_id) DO UPDATE SET last_seq=session_stream_heads.last_seq+1
    RETURNING last_seq INTO cursor_no;
    NEW.call_metadata := (CASE WHEN NEW.call_metadata IS NULL THEN '{}'::jsonb
                              WHEN jsonb_typeof(NEW.call_metadata)='object' THEN NEW.call_metadata
                              ELSE jsonb_build_object('legacy',NEW.call_metadata) END)
                         || jsonb_build_object('lamp_call_stream_seq_v5',cursor_no);
    INSERT INTO call_stream_events(session_id,seq_no,event_id) VALUES (NEW.session_id,cursor_no,NEW.id);
    RETURN NEW;
END;
$$;
-- This also publishes turns appended by a previous-version writer during rollout.
CREATE TRIGGER publish_call_turn BEFORE INSERT ON session_events FOR EACH ROW
    WHEN (NEW.modality IN ('AUDIO_CALL','VIDEO_CALL') AND NEW.role IN ('user','assistant'))
    EXECUTE FUNCTION lamp_publish_call_turn();

-- A missing elapsed-time observation is distinct from a measured zero.
ALTER TABLE eval_case_results ALTER COLUMN duration_us DROP NOT NULL;
UPDATE eval_case_results c SET duration_us=NULL FROM eval_runs r
WHERE c.run_id=r.id AND r.configuration->>'format'='lamp.eval.matrix.v1'
  AND c.evidence->'duration_unknown'='true'::jsonb AND c.duration_us=0;

CREATE INDEX eval_matrix_owner_started ON eval_runs(user_id,started_at DESC,id DESC)
WHERE configuration->>'format'='lamp.eval.matrix.v1';

-- Preserve the original one-row-per-case key. Each trial and its full trace
-- live once in the case's evidence, including when the view is downgraded.
CREATE VIEW eval_case_trials AS
SELECT c.run_id, c.case_id, (item->>'variant_index')::integer AS variant_index,
       item->>'variant' AS variant, (item->>'position')::integer AS position,
       (item->'trial'->>'trial')::integer AS trial_number,
       item->'trial'->>'status' AS status, item->'trial' AS trial,
       (item#>>'{trial,grade,score}')::double precision AS score,
       (item#>>'{trial,episode,metrics,prompt_tokens}')::bigint AS prompt_tokens,
       (item#>>'{trial,episode,metrics,completion_tokens}')::bigint AS completion_tokens,
       (item#>>'{trial,episode,metrics,llm_steps}')::bigint AS llm_steps,
       (item#>>'{trial,episode,metrics,artifact_bytes}')::bigint AS artifact_bytes,
       (item#>>'{trial,episode,metrics,ttft_ms}')::double precision AS ttft_ms,
       (item#>>'{trial,episode,metrics,ttfa_ms}')::double precision AS ttfa_ms,
       (item#>>'{trial,episode,metrics,elapsed_ms}')::double precision AS elapsed_ms,
       (item#>>'{trial,episode,metrics,cost_usd}')::double precision AS cost_usd
FROM eval_runs r JOIN eval_case_results c ON c.run_id=r.id
CROSS JOIN LATERAL jsonb_array_elements(
    CASE WHEN r.configuration->>'format'='lamp.eval.matrix.v1'
              AND jsonb_typeof(c.evidence->'trials')='array'
         THEN c.evidence->'trials' ELSE '[]'::jsonb END
) AS items(item);

COMMIT;
