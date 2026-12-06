BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF to_regclass(format('%I.lamp_schema_version',current_schema())) IS NULL
       OR NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=24) THEN
        RAISE EXCEPTION 'migration 0025 requires schema version 24';
    END IF;
END $$;

ALTER TABLE memories ADD COLUMN IF NOT EXISTS embedding_hnsw halfvec(1536);
CREATE OR REPLACE FUNCTION lamp_project_memory_embedding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Cosine is scale invariant. Normalize in float32 before narrowing so
    -- finite embeddings with large components still fit in float16.
    NEW.embedding_hnsw := CASE WHEN vector_dims(NEW.embedding)=1536
        THEN l2_normalize(NEW.embedding)::halfvec(1536) END;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER project_memory_embedding BEFORE INSERT OR UPDATE OF embedding,embedding_hnsw
    ON memories FOR EACH ROW EXECUTE FUNCTION lamp_project_memory_embedding();

-- Fast defaults for pre-migration journals. Their full contents are visible
-- to snapshots taken after installation. Future writes carry the top-level
-- transaction ID so an archive snapshot cannot cover a late commit by age.
ALTER TABLE run_stream_events
    ADD COLUMN IF NOT EXISTS recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    ADD COLUMN IF NOT EXISTS recorded_xid xid8 NOT NULL DEFAULT '0'::xid8;
ALTER TABLE call_stream_events
    ADD COLUMN IF NOT EXISTS recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    ADD COLUMN IF NOT EXISTS recorded_xid xid8 NOT NULL DEFAULT '0'::xid8;
ALTER TABLE run_stream_events ALTER COLUMN recorded_at SET DEFAULT clock_timestamp(),
    ALTER COLUMN recorded_xid SET DEFAULT pg_current_xact_id();
ALTER TABLE call_stream_events ALTER COLUMN recorded_at SET DEFAULT clock_timestamp(),
    ALTER COLUMN recorded_xid SET DEFAULT pg_current_xact_id();

CREATE TABLE IF NOT EXISTS stream_archive_watermarks (
    table_name text PRIMARY KEY CHECK (table_name IN ('run_stream_events','call_stream_events')),
    archived_before_at timestamptz NOT NULL DEFAULT '-infinity',
    archive_snapshot pg_snapshot,
    last_pruned_at timestamptz,
    pruned_rows bigint NOT NULL DEFAULT 0 CHECK (pruned_rows >= 0),
    CHECK (archive_snapshot IS NOT NULL OR archived_before_at = '-infinity')
);
INSERT INTO stream_archive_watermarks(table_name) VALUES ('run_stream_events'),('call_stream_events')
    ON CONFLICT DO NOTHING;

-- Preserve exact session cursors after discarding replay payloads. Store
-- 256 deletion receipts per block; erasure cascades with the owning session.
CREATE TABLE IF NOT EXISTS stream_archive_cursor_blocks (
    session_id uuid NOT NULL REFERENCES sessions ON DELETE CASCADE,
    block_no bigint NOT NULL CHECK (block_no>=0),
    pruned bit(256) NOT NULL,
    PRIMARY KEY(session_id,block_no)
);

-- Receipts still serve idempotency, cards, plan projections and evolution
-- after completion. Keep text deltas and model-step boundaries used by
-- the BFF lexer. Only transient progress is eligible.
CREATE OR REPLACE FUNCTION lamp_prunable_run_event(kind text) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT kind IN ('assistant.thinking.delta','turn.started','agent.tool.started')
$$;

CREATE OR REPLACE PROCEDURE lamp_backfill_memory_embeddings() LANGUAGE plpgsql AS $$
DECLARE last_id uuid;
BEGIN
    LOOP
        SET LOCAL lock_timeout = '5s';
        WITH batch AS MATERIALIZED (
            SELECT m.id FROM memories m JOIN dots d ON d.id=m.dot_id JOIN users u ON u.id=d.user_id
            WHERE (last_id IS NULL OR m.id>last_id) AND m.embedding_hnsw IS NULL
              AND vector_dims(m.embedding)=1536 AND NOT u.erasing
            ORDER BY m.id LIMIT 512 FOR KEY SHARE OF u FOR UPDATE OF m
        ), updated AS (
            -- The trigger computes the projection from the locked row.
            UPDATE memories m SET embedding_hnsw=NULL FROM batch WHERE m.id=batch.id RETURNING m.id
        )
        SELECT id INTO last_id FROM updated ORDER BY id DESC LIMIT 1;
        COMMIT;
        EXIT WHEN last_id IS NULL;
    END LOOP;
END $$;
COMMIT;

-- lamp:next
CALL lamp_backfill_memory_embeddings();

-- lamp:next
BEGIN;
SET LOCAL lock_timeout = '5s';
-- Interrupted concurrent builds can leave invalid relations of the same
-- name. Remove only our invalid index in this migration's own schema.
DO $$
DECLARE invalid_index name;
BEGIN
    FOR invalid_index IN SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
      JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname=current_schema() AND NOT i.indisvalid AND c.relname IN
        ('memories_embedding_hnsw_idx','run_stream_archive_candidates','call_stream_archive_candidates','session_events_call_stream_cursor')
    LOOP
        EXECUTE format('DROP INDEX %I.%I',current_schema(),invalid_index);
    END LOOP;
END $$;
COMMIT;

-- lamp:next
CREATE INDEX CONCURRENTLY IF NOT EXISTS memories_embedding_hnsw_idx
    ON memories USING hnsw (embedding_hnsw halfvec_cosine_ops) WITH (m = 16, ef_construction = 64)
    WHERE embedding_hnsw IS NOT NULL AND superseded_at IS NULL;

-- lamp:next
CREATE INDEX CONCURRENTLY IF NOT EXISTS run_stream_archive_candidates ON run_stream_events(recorded_at,session_id,seq_no)
    WHERE lamp_prunable_run_event(event_type);

-- lamp:next
CREATE INDEX CONCURRENTLY IF NOT EXISTS call_stream_archive_candidates ON call_stream_events(recorded_at,session_id,seq_no);

-- lamp:next
CREATE INDEX CONCURRENTLY IF NOT EXISTS session_events_call_stream_cursor
    ON session_events(session_id,((call_metadata->>'lamp_call_stream_seq_v5')::bigint))
    WHERE modality IN ('AUDIO_CALL','VIDEO_CALL') AND role IN ('user','assistant')
    AND jsonb_typeof(call_metadata->'lamp_call_stream_seq_v5')='number';

-- lamp:next
BEGIN;
SET LOCAL lock_timeout = '5s';
DROP PROCEDURE lamp_backfill_memory_embeddings();

-- The archiver sets archived_before_at AND archive_snapshot from its
-- verified export. The cutoff is an additional upper bound on that grant.
CREATE FUNCTION lamp_prune_archived_streams(cutoff timestamptz, batch_limit integer)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    mark stream_archive_watermarks%ROWTYPE;
    removed integer;
    total integer := 0;
    call_rows tid[];
BEGIN
    IF cutoff IS NULL OR batch_limit IS NULL OR batch_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'supply an archive cutoff and a batch limit between 1 and 10000' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
        RAISE EXCEPTION 'stream pruning requires read committed to recheck session admission' USING ERRCODE='25000';
    END IF;
    FOR mark IN SELECT * FROM stream_archive_watermarks
      WHERE archive_snapshot IS NOT NULL ORDER BY last_pruned_at NULLS FIRST,table_name
      FOR UPDATE SKIP LOCKED
    LOOP
        IF mark.table_name='run_stream_events' THEN
            WITH batch AS (
                SELECT j.session_id,j.seq_no FROM run_stream_events j
                JOIN agent_runs r ON (r.session_id,r.id)=(j.session_id,j.run_id)
                JOIN users u ON u.id=r.user_id
                WHERE j.recorded_at < least(cutoff,mark.archived_before_at)
                  AND pg_visible_in_snapshot(j.recorded_xid,mark.archive_snapshot)
                  AND lamp_prunable_run_event(j.event_type) AND NOT u.erasing
                  AND r.status IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')
                ORDER BY j.recorded_at,j.session_id,j.seq_no LIMIT (batch_limit-total)
                FOR KEY SHARE OF u SKIP LOCKED FOR SHARE OF r SKIP LOCKED FOR UPDATE OF j SKIP LOCKED
            ), deleted AS (
                DELETE FROM run_stream_events j USING batch b WHERE (j.session_id,j.seq_no)=(b.session_id,b.seq_no)
                RETURNING j.session_id,j.seq_no
            ), stamped AS (
                INSERT INTO stream_archive_cursor_blocks(session_id,block_no,pruned)
                SELECT session_id,(seq_no-1)/256,bit_or(set_bit(B'0'::bit(256),((seq_no-1)%256)::int,1))
                FROM deleted GROUP BY session_id,(seq_no-1)/256
                ON CONFLICT (session_id,block_no) DO UPDATE SET pruned=stream_archive_cursor_blocks.pruned|EXCLUDED.pruned
            )
            SELECT count(*) INTO removed FROM deleted;
        ELSE
            -- Block the FK key-share taken by every run admission. A run
            -- could have committed after our snapshot but before we locked
            -- its session; recheck from a new snapshot in the DELETE.
            SELECT array_agg(batch.tid) INTO call_rows FROM (
                SELECT j.ctid AS tid FROM call_stream_events j JOIN sessions s ON s.id=j.session_id
                JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
                WHERE j.recorded_at < least(cutoff,mark.archived_before_at)
                  AND pg_visible_in_snapshot(j.recorded_xid,mark.archive_snapshot) AND NOT u.erasing
                  AND NOT EXISTS (SELECT FROM agent_runs r WHERE r.session_id=s.id
                    AND r.status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'))
                ORDER BY j.recorded_at,j.session_id,j.seq_no LIMIT (batch_limit-total)
                FOR KEY SHARE OF u SKIP LOCKED FOR UPDATE OF s,j SKIP LOCKED
            ) batch;
            DELETE FROM call_stream_events j WHERE j.ctid=ANY(call_rows)
              AND NOT EXISTS (SELECT FROM agent_runs r WHERE r.session_id=j.session_id
                  AND r.status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'));
            GET DIAGNOSTICS removed = ROW_COUNT;
        END IF;
        UPDATE stream_archive_watermarks SET last_pruned_at=clock_timestamp(),pruned_rows=pruned_rows+removed
            WHERE table_name=mark.table_name;
        total := total + removed;
        EXIT WHEN total=batch_limit;
    END LOOP;
    RETURN total;
END $$;

UPDATE lamp_schema_version SET version=25 WHERE id=1 AND version=24;
COMMIT;
