BEGIN;
SET LOCAL lock_timeout = '5s';
-- Wait for pending writes and exclude new ones through the rollback.
LOCK TABLE proactive_inbox_items, memory_evidence_anchors IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=42 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0042 rollback requires schema version 42';
    END IF;
    IF EXISTS (SELECT FROM proactive_inbox_items) THEN
        RAISE EXCEPTION 'rollback would discard proactive inbox items';
    END IF;
    IF EXISTS (SELECT FROM memory_evidence_anchors) THEN
        RAISE EXCEPTION 'rollback would discard memory evidence anchors';
    END IF;
END $$;

DROP TABLE memory_evidence_anchors, proactive_inbox_items, session_write_fences;
ALTER TABLE lamp_schema_version DROP COLUMN min_binary_version;
UPDATE lamp_schema_version SET version=41 WHERE id=1 AND version=42;
COMMIT;
