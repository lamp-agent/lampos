BEGIN;

DROP TRIGGER advance_digest_generation ON episodic_digests;
DROP TRIGGER advance_core_generation ON user_core_memory_blocks;
DROP TRIGGER advance_fact_generation ON memories;
DROP TRIGGER advance_lineage_generation ON sessions;
DROP TRIGGER advance_timeline_generation ON session_timeline_operations;
DROP TRIGGER advance_canvas_generation ON canvas_revisions;
DROP TRIGGER advance_tool_generation ON speculative_mutations;
DROP FUNCTION lamp_advance_generation();
DROP INDEX speculative_pending_timelines;
DROP TABLE speculative_mutations;
ALTER TABLE users DROP COLUMN memory_gen, DROP COLUMN mutation_gen;
ALTER TABLE computer_nodes DROP COLUMN memory_pressure;

COMMIT;
