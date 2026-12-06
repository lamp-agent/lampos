BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF to_regclass(format('%I.stream_archive_watermarks',current_schema())) IS NULL
       OR NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=25) THEN
        RAISE EXCEPTION 'rollback 0025 requires schema version 25';
    END IF;
END $$;
-- Version 24 cannot replay an archived cursor. Serialize this check with
-- pruning and refuse a lossy downgrade after either journal has been pruned.
LOCK TABLE stream_archive_watermarks IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT FROM stream_archive_watermarks WHERE pruned_rows>0)
       OR EXISTS (SELECT FROM stream_archive_cursor_blocks) THEN
        RAISE EXCEPTION 'restore archived journal rows before downgrading schema 25';
    END IF;
END $$;
DROP FUNCTION lamp_prune_archived_streams(timestamptz,integer);
DROP TABLE stream_archive_watermarks;
DROP TABLE stream_archive_cursor_blocks;
DROP INDEX session_events_call_stream_cursor;
DROP INDEX call_stream_archive_candidates;
DROP INDEX run_stream_archive_candidates;
DROP FUNCTION lamp_prunable_run_event(text);
ALTER TABLE call_stream_events DROP COLUMN recorded_at, DROP COLUMN recorded_xid;
ALTER TABLE run_stream_events DROP COLUMN recorded_at, DROP COLUMN recorded_xid;
DROP TRIGGER project_memory_embedding ON memories;
DROP FUNCTION lamp_project_memory_embedding();
ALTER TABLE memories DROP COLUMN embedding_hnsw;
UPDATE lamp_schema_version SET version=24 WHERE id=1 AND version=25;
COMMIT;
