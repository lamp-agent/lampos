package agenteval

import (
	"context"
	"database/sql"
	"errors"
)

// The column check alone cannot detect disabled invalidation triggers.
// Check every owner of canonical mutations before starting runtime workers.
func CheckGenerationSchema(ctx context.Context, db *sql.DB) error {
	probe := `SELECT u.memory_gen,u.mutation_gen,w.user_id,w.session_id,w.operation_hash,w.expires_at_us
		FROM users u CROSS JOIN speculative_mutations w LIMIT 0`
	if _, err := db.ExecContext(ctx, probe); err != nil {
		return err
	}
	// pg_trigger.tgtype bitmask: AFTER ROW (1) plus the required
	// combination of INSERT (4), DELETE (8) and UPDATE (16).
	const query = `SELECT count(*)=7 FROM pg_catalog.pg_trigger
			WHERE tgenabled IN ('O','A') AND tgfoid='lamp_advance_generation()'::regprocedure
			AND (tgrelid, tgname, tgtype) IN (
				('speculative_mutations'::regclass,'advance_tool_generation',13),
				('canvas_revisions'::regclass,'advance_canvas_generation',5),
				('session_timeline_operations'::regclass,'advance_timeline_generation',29),
				('sessions'::regclass,'advance_lineage_generation',17),
				('memories'::regclass,'advance_fact_generation',29),
				('user_core_memory_blocks'::regclass,'advance_core_generation',29),
				('episodic_digests'::regclass,'advance_digest_generation',29)
			)`
	var ready bool
	if err := db.QueryRowContext(ctx, query).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("missing or disabled speculative generation trigger")
	}
	return nil
}
