BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=30) THEN
        RAISE EXCEPTION 'migration 0031 requires schema version 30';
    END IF;
END $$;

-- An owner deletion is never eligible for historical recall. Retaining the
-- closed row also fences retries against the same stable tool operation ID.
ALTER TABLE memories ADD COLUMN forgotten_at timestamptz,
    ADD CONSTRAINT memories_forgotten_closed CHECK (forgotten_at IS NULL OR superseded_at IS NOT NULL) NOT VALID;
ALTER TABLE memory_edges ADD COLUMN forgotten_at timestamptz,
    ADD CONSTRAINT memory_edges_forgotten_closed CHECK (forgotten_at IS NULL OR invalidated_at IS NOT NULL) NOT VALID;
ALTER TABLE users ADD COLUMN memory_forget_gen bigint NOT NULL DEFAULT 0;
ALTER TABLE memory_entities ADD COLUMN normalized_aliases text[] NOT NULL DEFAULT '{}',
    ADD CONSTRAINT memory_aliases_bounded CHECK (cardinality(normalized_aliases)<=16) NOT VALID;

-- A separate, initially empty index avoids rebuilding a live entity table.
-- Scope, deletion and generation are owned by the parent entity. Existing
-- entities are indexed lazily on their next evidence-backed update.
CREATE TABLE memory_entity_vectors (
    entity_id uuid PRIMARY KEY REFERENCES memory_entities(id) ON DELETE CASCADE,
    embedding halfvec(1536) NOT NULL
);
CREATE INDEX memory_entity_vectors_hnsw ON memory_entity_vectors USING hnsw (embedding halfvec_cosine_ops);

-- v27 discarded semantic suffixes such as C++ or C#. Retain the original
-- entity ID and its evidence while repairing recoverable unambiguous keys.
UPDATE memory_entities m SET normalized_name=lower(m.canonical_name)
FROM dots d JOIN users u ON u.id=d.user_id
WHERE m.dot_id=d.id AND NOT u.erasing AND m.canonical_name ~ '^[[:alnum:]]+[+#]+$'
  AND m.normalized_name=lower(regexp_replace(m.canonical_name,'[+#]+$',''))
  AND NOT EXISTS (SELECT FROM memory_entities x WHERE x.dot_id=m.dot_id AND x.scope=m.scope
    AND x.agent_id IS NOT DISTINCT FROM m.agent_id AND x.normalized_name=lower(m.canonical_name));

-- Bound lookups to the authorized Dot. In particular, independently sourced
-- edges with similar text in another scope must retain their evidence.
CREATE FUNCTION lamp_forget_memory_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE memory_edges e
       SET forgotten_at=NEW.forgotten_at,
           invalidated_at=coalesce(e.invalidated_at,greatest(e.ingested_at,NEW.forgotten_at)),
           valid_to=least(e.valid_to,greatest(e.valid_from,NEW.forgotten_at))
     WHERE e.dot_id=NEW.dot_id AND e.forgotten_at IS NULL AND
        (e.source_memory_id=NEW.id OR
         (e.source_memory_id IS NULL AND e.scope=NEW.scope
          AND e.agent_id IS NOT DISTINCT FROM NEW.agent_id
          AND lower(btrim(e.fact))=lower(btrim(NEW.content))));

    UPDATE users SET memory_forget_gen=memory_forget_gen+1
     WHERE id=(SELECT user_id FROM dots WHERE id=NEW.dot_id);
    RETURN NULL;
END $$;
CREATE TRIGGER forget_memory_evidence AFTER UPDATE OF forgotten_at ON memories
    FOR EACH ROW WHEN (OLD.forgotten_at IS NULL AND NEW.forgotten_at IS NOT NULL)
    EXECUTE FUNCTION lamp_forget_memory_evidence();

-- Through v30 the Studio DELETE was the only writer retiring a fact with
-- neither a replacement nor a retraction reason. Keep legitimate corrections.
-- A merged copy is the same evidence and cannot outlive a forgotten winner.
WITH RECURSIVE prior(dot_id,id,removed_at) AS (
    SELECT m.dot_id,m.id,m.superseded_at FROM memories m
    JOIN dots d ON d.id=m.dot_id JOIN users u ON u.id=d.user_id
    WHERE m.superseded_at IS NOT NULL AND m.superseded_by_id IS NULL
      AND m.retraction_reason IS NULL AND NOT u.erasing
    UNION
    SELECT m.dot_id,m.id,p.removed_at FROM prior p JOIN memories m
      ON m.dot_id=p.dot_id AND m.superseded_by_id=p.id AND m.retraction_reason='duplicate'
)
UPDATE memories m SET forgotten_at=p.removed_at,superseded_at=m.superseded_at
FROM prior p WHERE m.id=p.id AND m.dot_id=p.dot_id;

UPDATE lamp_schema_version SET version=31 WHERE id=1 AND version=30;
COMMIT;
