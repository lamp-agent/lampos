package memory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

const consolidationBatch = 256

var ErrConsolidationPaused = errors.New("memory consolidation paused")

type ConsolidationScope struct {
	Session harness.Session
	Global  bool
	Lease   Lease
}

// Consolidate applies one bounded batch under the current session policy and
// run lease. The receipt rolls back with the batch and makes a recovered run
// idempotent if it lost its completion response.
func (p Postgres) Consolidate(ctx context.Context, scope ConsolidationScope) error {
	if defcon.Current() >= defcon.CoreSurvival {
		return ErrConsolidationPaused
	}
	return p.locked(ctx, scope.Session, scope.Global, scope.Lease, func(tx *sql.Tx, _ string, _, _ uint64) error {
		if defcon.Current() >= defcon.CoreSurvival {
			return ErrConsolidationPaused
		}
		var eligible bool
		if err := tx.QueryRowContext(ctx, `SELECT run_kind='MEMORY_WEAVE' AND input @> '{"consolidate_memory":true}'::jsonb
			FROM agent_runs WHERE id=$1`, scope.Lease.RunID).Scan(&eligible); err != nil {
			return fmt.Errorf("read consolidation job: %w", err)
		}
		if !eligible {
			return api.ErrForbidden
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO memory_weave_plans(run_id,plan)
			VALUES($1,'{"consolidated":true}') ON CONFLICT DO NOTHING`, scope.Lease.RunID)
		if err != nil {
			return fmt.Errorf("record consolidation receipt: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			var applied bool
			if err = tx.QueryRowContext(ctx, `SELECT plan='{"consolidated":true}'::jsonb
				FROM memory_weave_plans WHERE run_id=$1`, scope.Lease.RunID).Scan(&applied); err != nil {
				return fmt.Errorf("read consolidation receipt: %w", err)
			}
			if !applied {
				return api.ErrConflict
			}
			return nil
		}
		args := []any{scope.Session.DotID, scope.Session.AgentID, scope.Global, consolidationBatch}
		if _, err = tx.ExecContext(ctx, mergeDuplicateFacts, args...); err != nil {
			return fmt.Errorf("merge duplicate facts: %w", err)
		}
		if _, err = tx.ExecContext(ctx, refreshSalience, args...); err != nil {
			return fmt.Errorf("refresh memory salience: %w", err)
		}
		if _, err = tx.ExecContext(ctx, pruneOrphanEntities, args...); err != nil {
			return fmt.Errorf("prune orphan memory entities: %w", err)
		}
		if defcon.Current() >= defcon.CoreSurvival {
			return ErrConsolidationPaused
		}
		return nil
	})
}

const consolidationVisibility = `m.dot_id=$1
 AND (($3 AND m.scope='USER_GLOBAL') OR (m.scope='AGENT_SCOPED' AND m.agent_id=$2))`

// A near-duplicate can vary in case, spacing or a final period. Preserve the
// remaining text, including punctuation, negation and numbers. Keeping each
// superseded row in the winner's history preserves the exact evidence ranges
// of all observations, including ranges from different sessions.
const mergeDuplicateFacts = `WITH active AS (
 SELECT m.id,m.scope,m.agent_id,m.memory_kind,m.valid_from,
   regexp_replace(btrim(regexp_replace(lower(m.content), '[[:space:]]+', ' ', 'g')), '[.]$', '') AS normalized
 FROM memories m WHERE ` + consolidationVisibility + ` AND m.superseded_at IS NULL AND m.valid_from<=now()
), pairs AS (
 SELECT id,first_value(id) OVER (PARTITION BY scope,agent_id,memory_kind,normalized ORDER BY valid_from,id) AS winner,
   valid_from FROM active WHERE normalized<>''
), duplicate_ids AS MATERIALIZED (
 SELECT id,winner FROM pairs WHERE id<>winner ORDER BY valid_from,id LIMIT $4
), duplicates AS MATERIALIZED (
 SELECT m.id,d.winner,m.salience,m.access_count,m.last_accessed_at,m.salience_updated_at,
   m.source_session_id,m.source_start_seq,m.source_end_seq,m.scope,m.agent_id,m.valid_from
 FROM duplicate_ids d JOIN memories m USING(id)
 ORDER BY m.id FOR UPDATE OF m
), totals AS (
 SELECT winner,max(salience) AS salience,sum(access_count) AS accesses,
   max(last_accessed_at) AS last_accessed_at,max(salience_updated_at) AS salience_updated_at
 FROM duplicates GROUP BY winner
), citation AS (
 SELECT DISTINCT ON (d.winner) d.winner,d.source_session_id,d.source_start_seq,d.source_end_seq
 FROM duplicates d JOIN sessions s ON s.id=d.source_session_id AND s.dot_id=$1
   AND (d.scope='USER_GLOBAL' OR s.agent_id=d.agent_id)
 ORDER BY d.winner,d.valid_from,d.id
), merged AS (
 UPDATE memories m SET salience=greatest(m.salience,t.salience),
   access_count=least(2147483647,m.access_count::bigint+t.accesses)::integer,
   last_accessed_at=greatest(m.last_accessed_at,t.last_accessed_at),
   salience_updated_at=greatest(m.salience_updated_at,t.salience_updated_at),
   source_session_id=coalesce(m.source_session_id,c.source_session_id),
   source_start_seq=coalesce(m.source_start_seq,c.source_start_seq),
   source_end_seq=coalesce(m.source_end_seq,c.source_end_seq)
 FROM totals t LEFT JOIN citation c USING(winner)
 WHERE m.id=t.winner RETURNING m.id,m.valid_from
)
UPDATE memories m SET superseded_at=greatest(now(),m.valid_from,w.valid_from),
 superseded_by_id=w.id,retraction_reason='duplicate'
FROM duplicates d JOIN merged w ON w.id=d.winner WHERE m.id=d.id`

// The per-fact timestamp meters updates across all sessions authorized to share
// the fact. Reinforcement requires a recall since the last pass. Inactivity
// applies exponential decay to low-salience facts over the elapsed interval.
const refreshSalience = `WITH due AS (
 SELECT m.id FROM memories m
 WHERE ` + consolidationVisibility + ` AND m.superseded_at IS NULL AND m.valid_from<=now()
   AND greatest(m.created_at,m.salience_updated_at)<=now()-interval '1 day'
   AND ((m.access_count>0 AND m.last_accessed_at>coalesce(m.salience_updated_at,'-infinity'))
        OR (m.salience>0.1 AND m.salience<=2.0 AND greatest(m.created_at,m.last_accessed_at)<=now()-interval '1 day'))
 ORDER BY greatest(m.created_at,m.salience_updated_at),m.id LIMIT $4
)
UPDATE memories m SET salience_updated_at=now(),salience=CASE
 WHEN m.access_count>0 AND m.last_accessed_at>coalesce(m.salience_updated_at,'-infinity')
   THEN least(10.0,m.salience+0.20*ln(1.0+m.access_count))
 ELSE greatest(0.1,m.salience*exp(-0.014*extract(epoch FROM
   (now()-greatest(m.created_at,m.last_accessed_at,m.salience_updated_at)))/86400.0))
 END
FROM due WHERE m.id=due.id`

// Inactive edges still refer to historical facts. Their endpoints remain
// available to temporal recall, and only unreferenced entities age out.
const pruneOrphanEntities = `WITH orphans AS (
 SELECT m.id FROM memory_entities m
 WHERE ` + consolidationVisibility + ` AND m.updated_at<now()-interval '30 days'
   AND NOT EXISTS (SELECT 1 FROM memory_edges e WHERE e.dot_id=m.dot_id AND e.source_entity_id=m.id)
   AND NOT EXISTS (SELECT 1 FROM memory_edges e WHERE e.dot_id=m.dot_id AND e.target_entity_id=m.id)
 ORDER BY m.updated_at,m.id LIMIT $4
)
DELETE FROM memory_entities m USING orphans o WHERE m.id=o.id`
