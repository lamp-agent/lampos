BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF to_regclass(format('%I.lamp_schema_version',current_schema())) IS NULL
       OR NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=27) THEN
        RAISE EXCEPTION 'rollback 0027 requires schema version 27';
    END IF;
END $$;

-- Refuse the rollback if older binaries cannot consume a committed core block.
ALTER TABLE user_core_memory_blocks
    DROP CONSTRAINT user_core_memory_blocks_content_check,
    ADD CONSTRAINT user_core_memory_blocks_content_check CHECK (octet_length(content) BETWEEN 1 AND 400);

DROP TABLE memory_edges;
DROP TABLE memory_entities;
DROP FUNCTION lamp_guard_memory_edge_sources();
DROP FUNCTION lamp_advance_memory_graph_generation();
ALTER TABLE sessions DROP COLUMN memory_consolidation_after;

DROP TRIGGER advance_fact_generation ON memories;
ALTER TABLE memories
    DROP COLUMN memory_kind,
    DROP COLUMN salience,
    DROP COLUMN access_count,
    DROP COLUMN last_accessed_at,
    DROP COLUMN salience_updated_at;
CREATE TRIGGER advance_fact_generation AFTER INSERT OR UPDATE OR DELETE ON memories
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('dot','memory');

UPDATE lamp_schema_version SET version=26 WHERE id=1 AND version=27;
COMMIT;
