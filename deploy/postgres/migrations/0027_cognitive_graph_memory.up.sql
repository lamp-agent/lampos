BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF to_regclass(format('%I.lamp_schema_version',current_schema())) IS NULL
       OR NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=26) THEN
        RAISE EXCEPTION 'migration 0027 requires schema version 26';
    END IF;
END $$;

-- The new core bound accepts every row admitted by the old bound.
ALTER TABLE user_core_memory_blocks
    DROP CONSTRAINT user_core_memory_blocks_content_check,
    ADD CONSTRAINT user_core_memory_blocks_content_check CHECK (octet_length(content) BETWEEN 1 AND 4096);

ALTER TABLE memories
    ADD COLUMN memory_kind text NOT NULL DEFAULT 'SEMANTIC' CHECK (memory_kind IN ('SEMANTIC','PROCEDURAL')),
    ADD COLUMN salience real NOT NULL DEFAULT 1.0 CHECK (salience BETWEEN 0.0 AND 10.0),
    ADD COLUMN access_count integer NOT NULL DEFAULT 0 CHECK (access_count >= 0),
    ADD COLUMN last_accessed_at timestamptz,
    ADD COLUMN salience_updated_at timestamptz;

ALTER TABLE sessions ADD COLUMN memory_consolidation_after timestamptz;

CREATE TABLE memory_entities (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dot_id uuid NOT NULL REFERENCES dots(id) ON DELETE CASCADE,
    scope text NOT NULL CHECK (scope IN ('USER_GLOBAL','AGENT_SCOPED')),
    agent_id text COLLATE "C" REFERENCES agent_definitions(id),
    canonical_name text NOT NULL,
    entity_type text NOT NULL,
    summary text NOT NULL DEFAULT '',
    normalized_name text NOT NULL,
    salience real NOT NULL DEFAULT 1.0 CHECK (salience BETWEEN 0.0 AND 10.0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (dot_id,id),
    CHECK ((scope='USER_GLOBAL')=(agent_id IS NULL))
);
CREATE UNIQUE INDEX memory_entities_identity ON memory_entities(dot_id,scope,COALESCE(agent_id,''),normalized_name);
CREATE INDEX memory_entities_name ON memory_entities(dot_id,normalized_name);
CREATE INDEX memory_entities_search ON memory_entities USING gin(to_tsvector('simple',canonical_name || ' ' || summary));
CREATE INDEX memory_entities_agent ON memory_entities(agent_id) WHERE agent_id IS NOT NULL;

CREATE TABLE memory_edges (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dot_id uuid NOT NULL REFERENCES dots(id) ON DELETE CASCADE,
    scope text NOT NULL CHECK (scope IN ('USER_GLOBAL','AGENT_SCOPED')),
    agent_id text COLLATE "C" REFERENCES agent_definitions(id),
    source_entity_id uuid NOT NULL,
    target_entity_id uuid NOT NULL,
    relation text NOT NULL,
    fact text NOT NULL,
    weight real NOT NULL DEFAULT 1.0 CHECK (weight > 0 AND weight < 'Infinity'::real),
    valid_from timestamptz NOT NULL DEFAULT clock_timestamp(),
    valid_to timestamptz,
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    invalidated_at timestamptz,
    superseded_by_id uuid,
    source_memory_id uuid REFERENCES memories(id) ON DELETE SET NULL,
    source_session_id uuid REFERENCES sessions(id) ON DELETE SET NULL,
    UNIQUE (dot_id,id),
    FOREIGN KEY (dot_id,source_entity_id) REFERENCES memory_entities(dot_id,id) ON DELETE CASCADE,
    FOREIGN KEY (dot_id,target_entity_id) REFERENCES memory_entities(dot_id,id) ON DELETE CASCADE,
    FOREIGN KEY (dot_id,superseded_by_id) REFERENCES memory_edges(dot_id,id),
    CHECK ((scope='USER_GLOBAL')=(agent_id IS NULL)),
    CHECK (valid_to IS NULL OR valid_to >= valid_from),
    CHECK (invalidated_at IS NULL OR invalidated_at >= ingested_at),
    CHECK (superseded_by_id IS NULL OR (invalidated_at IS NOT NULL AND superseded_by_id <> id))
);
CREATE INDEX memory_edges_active_source ON memory_edges(dot_id,source_entity_id) WHERE invalidated_at IS NULL;
CREATE INDEX memory_edges_active_target ON memory_edges(dot_id,target_entity_id) WHERE invalidated_at IS NULL;
CREATE INDEX memory_edges_source_history ON memory_edges(dot_id,source_entity_id);
CREATE INDEX memory_edges_target_history ON memory_edges(dot_id,target_entity_id);
CREATE INDEX memory_edges_replacement ON memory_edges(dot_id,superseded_by_id) WHERE superseded_by_id IS NOT NULL;
CREATE INDEX memory_edges_memory ON memory_edges(source_memory_id) WHERE source_memory_id IS NOT NULL;
CREATE INDEX memory_edges_session ON memory_edges(source_session_id) WHERE source_session_id IS NOT NULL;
CREATE INDEX memory_edges_agent ON memory_edges(agent_id) WHERE agent_id IS NOT NULL;

CREATE FUNCTION lamp_guard_memory_edge_sources() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.source_memory_id IS NOT NULL AND NOT EXISTS (
        SELECT FROM memories WHERE id=NEW.source_memory_id AND dot_id=NEW.dot_id
    )) OR (NEW.source_session_id IS NOT NULL AND NOT EXISTS (
        SELECT FROM sessions WHERE id=NEW.source_session_id AND dot_id=NEW.dot_id
    )) THEN
        RAISE EXCEPTION 'graph evidence unavailable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_memory_edge_sources BEFORE INSERT OR UPDATE OF dot_id,source_memory_id,source_session_id ON memory_edges
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_memory_edge_sources();
CREATE TRIGGER erasure_memory_entity BEFORE INSERT OR UPDATE ON memory_entities
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('dot');
CREATE TRIGGER erasure_memory_edge BEFORE INSERT OR UPDATE ON memory_edges
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('dot');

-- Access accounting and the consolidation clock do not change ranked content.
DROP TRIGGER advance_fact_generation ON memories;
CREATE TRIGGER advance_fact_generation AFTER INSERT OR DELETE OR UPDATE OF
    id,dot_id,kind,content,metadata,embedding,created_at,scope,agent_id,valid_from,superseded_at,
    superseded_by_id,retraction_reason,source_session_id,source_start_seq,source_end_seq,
    normalized_search,embedding_hnsw,memory_kind,salience ON memories
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('dot','memory');

CREATE FUNCTION lamp_advance_memory_graph_generation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    prior_dot uuid;
    current_dot uuid;
BEGIN
    IF TG_OP <> 'INSERT' THEN prior_dot := OLD.dot_id; END IF;
    IF TG_OP <> 'DELETE' THEN current_dot := NEW.dot_id; END IF;
    -- A cascading erasure can run after the Dot itself is gone.
    UPDATE users SET mutation_gen=mutation_gen+1,memory_gen=memory_gen+1
    WHERE id IN (SELECT d.user_id FROM dots d WHERE d.id IN (prior_dot,current_dot));
    RETURN NULL;
END $$;
CREATE TRIGGER advance_entity_generation AFTER INSERT OR UPDATE OR DELETE ON memory_entities
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_memory_graph_generation();
CREATE TRIGGER advance_edge_generation AFTER INSERT OR UPDATE OR DELETE ON memory_edges
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_memory_graph_generation();

UPDATE lamp_schema_version SET version=27 WHERE id=1 AND version=26;
COMMIT;
