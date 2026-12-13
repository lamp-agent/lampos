BEGIN;
SET LOCAL lock_timeout = '5s';
-- Observe the last committed evidence changes before checking the guard.
LOCK TABLE memories, memory_edges, users, memory_entities, memory_entity_vectors
    IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=31) THEN
        RAISE EXCEPTION 'rollback 0031 requires schema version 31';
    END IF;
    IF EXISTS (SELECT FROM memories WHERE forgotten_at IS NOT NULL)
       OR EXISTS (SELECT FROM memory_edges WHERE forgotten_at IS NOT NULL)
       OR EXISTS (SELECT FROM users WHERE memory_forget_gen<>0)
       OR EXISTS (SELECT FROM memory_entity_vectors)
       OR EXISTS (SELECT FROM memory_entities WHERE cardinality(normalized_aliases)>0) THEN
        RAISE EXCEPTION 'rollback 0031 would expose forgotten evidence or discard aliases';
    END IF;
END $$;
DROP TRIGGER forget_memory_evidence ON memories;
DROP FUNCTION lamp_forget_memory_evidence();
DROP TABLE memory_entity_vectors;
ALTER TABLE memory_entities DROP COLUMN normalized_aliases;
ALTER TABLE users DROP COLUMN memory_forget_gen;
ALTER TABLE memory_edges DROP COLUMN forgotten_at;
ALTER TABLE memories DROP COLUMN forgotten_at;
UPDATE lamp_schema_version SET version=30 WHERE id=1 AND version=31;
COMMIT;
