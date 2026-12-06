BEGIN;

ALTER TABLE computer_nodes ADD COLUMN memory_pressure boolean NOT NULL DEFAULT false;
-- Sessions of one owner share a personal computer and global memory.
ALTER TABLE users
    ADD COLUMN mutation_gen bigint NOT NULL DEFAULT 0 CHECK (mutation_gen >= 0),
    ADD COLUMN memory_gen bigint NOT NULL DEFAULT 0 CHECK (memory_gen >= 0);

-- Only outstanding writes have a row. Never infer success from elapsed time:
-- an asynchronous computer job can outlive its submitting runtime's lease.
CREATE TABLE speculative_mutations (
    user_id uuid NOT NULL REFERENCES users(id),
    session_id uuid NOT NULL REFERENCES sessions(id),
    operation_hash bytea NOT NULL CHECK (octet_length(operation_hash) = 32),
    -- Only for hard-expiring desktop sessions, in UTC Unix microseconds.
    expires_at_us bigint,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (user_id, session_id, operation_hash)
);
CREATE INDEX speculative_pending_timelines ON session_timeline_operations(user_id) WHERE state='PENDING';

-- The row change and its epoch are visible in the same MVCC snapshot. An
-- update transferring evidence invalidates the old and new owner together.
CREATE FUNCTION lamp_advance_generation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    prior uuid;
    current_owner uuid;
BEGIN
    IF TG_ARGV[0] = 'dot' THEN
        IF TG_OP <> 'INSERT' THEN SELECT user_id INTO STRICT prior FROM dots WHERE id=OLD.dot_id; END IF;
        IF TG_OP <> 'DELETE' THEN SELECT user_id INTO STRICT current_owner FROM dots WHERE id=NEW.dot_id; END IF;
    ELSIF TG_ARGV[0] = 'session' THEN
        IF TG_OP <> 'INSERT' THEN
            SELECT d.user_id INTO STRICT prior FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=OLD.session_id;
        END IF;
        IF TG_OP <> 'DELETE' THEN
            SELECT d.user_id INTO STRICT current_owner FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=NEW.session_id;
        END IF;
    ELSE
        IF TG_OP <> 'INSERT' THEN prior := OLD.user_id; END IF;
        IF TG_OP <> 'DELETE' THEN current_owner := NEW.user_id; END IF;
    END IF;
    UPDATE users SET mutation_gen=mutation_gen+1,
        memory_gen=memory_gen+CASE WHEN TG_ARGV[1]='memory' THEN 1 ELSE 0 END
    WHERE id IN (prior,current_owner);
    RETURN NULL;
END $$;

CREATE TRIGGER advance_tool_generation AFTER INSERT OR DELETE ON speculative_mutations
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('user','tool');
CREATE TRIGGER advance_canvas_generation AFTER INSERT ON canvas_revisions
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('dot','tool');
CREATE TRIGGER advance_timeline_generation AFTER INSERT OR UPDATE OF state OR DELETE ON session_timeline_operations
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('user','tool');
CREATE TRIGGER advance_lineage_generation AFTER UPDATE OF lineage_revision,target_edge_device_id,target_mount_id ON sessions
    FOR EACH ROW WHEN (OLD.lineage_revision <> NEW.lineage_revision OR
        OLD.target_edge_device_id IS DISTINCT FROM NEW.target_edge_device_id OR
        OLD.target_mount_id IS DISTINCT FROM NEW.target_mount_id)
    EXECUTE FUNCTION lamp_advance_generation('dot','tool');
CREATE TRIGGER advance_fact_generation AFTER INSERT OR UPDATE OR DELETE ON memories
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('dot','memory');
CREATE TRIGGER advance_core_generation AFTER INSERT OR UPDATE OR DELETE ON user_core_memory_blocks
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('user','memory');
CREATE TRIGGER advance_digest_generation AFTER INSERT OR UPDATE OR DELETE ON episodic_digests
    FOR EACH ROW EXECUTE FUNCTION lamp_advance_generation('session','memory');

COMMIT;
