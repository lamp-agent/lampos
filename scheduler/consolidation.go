package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func validConsolidationInterval(interval time.Duration) bool {
	return interval == 0 || interval >= time.Microsecond
}

// Consolidation shares the private maintenance lane with weaving. Lock the
// session and advance its admission deadline in the enqueue transaction so
// another replica cannot issue the same periodic work.
func (p Pulse) consolidate(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var sid, tenant string
	err := tx.QueryRowContext(ctx, `SELECT s.id,u.tenant_subject`+idleMemorySessions+`
		AND (s.memory_consolidation_after IS NULL OR s.memory_consolidation_after<=now())
		AND (
			EXISTS (SELECT 1 FROM memories m WHERE m.dot_id=d.id AND m.superseded_at IS NULL AND `+maintenanceMemoryScope+`)
			OR EXISTS (SELECT 1 FROM memory_entities m WHERE m.dot_id=d.id AND `+maintenanceMemoryScope+`)
		)
		ORDER BY s.memory_consolidation_after NULLS FIRST,s.last_activity_at,s.id
		LIMIT 1 FOR NO KEY UPDATE OF s SKIP LOCKED FOR KEY SHARE OF u SKIP LOCKED`, p.WeaveIdleAfter.Microseconds()).Scan(&sid, &tenant)
	if errors.Is(err, sql.ErrNoRows) {
		return noWork, nil
	}
	if err != nil {
		return noWork, err
	}
	if defcon.Current() >= defcon.CoreSurvival {
		return noWork, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE sessions SET memory_consolidation_after=now()+$2::bigint*interval '1 microsecond' WHERE id=$1`,
		sid, p.MemoryConsolidationInterval.Microseconds()); err != nil {
		return noWork, err
	}
	ctx, span := telemetry.Start(ctx, "scheduler.consolidate_memory", telemetry.Session(sid))
	id, err := enqueue(ctx, tx, sid, tenant, "MEMORY_WEAVE", scheduledInput{ConsolidateMemory: true}, []byte("{}"))
	if err == nil && span.IsRecording() {
		span.SetAttributes(telemetry.Run(id))
	}
	telemetry.End(span, err)
	return queued, err
}

const maintenanceMemoryScope = `(
	(m.scope='USER_GLOBAL' AND v.memory_policy='GLOBAL_AND_AGENT' AND coalesce(pin.memory_policy,v.memory_policy)='GLOBAL_AND_AGENT')
	OR (m.scope='AGENT_SCOPED' AND m.agent_id=s.agent_id)
)`
