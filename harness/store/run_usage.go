package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"math"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

type runUsageKey struct {
	runID     string
	operation [32]byte
}

func receiptKey(id, operation string, u api.RunUsage) (runUsageKey, error) {
	if len(operation) > 512 || strings.TrimSpace(operation) == "" || u.InputTokens < 0 || u.CachedTokens < 0 || u.CachedTokens > u.InputTokens ||
		u.OutputTokens < 0 || u.ToolCalls < 0 || u.CostMicros < 0 || u.ChildRuns != 0 || u.VerifierCalls < 0 || u.UnpricedCalls < 0 {
		return runUsageKey{}, api.ErrInvalid
	}
	return runUsageKey{id, sha256.Sum256([]byte(operation))}, nil
}

func addUsage(a, b api.RunUsage) (api.RunUsage, error) {
	if a.InputTokens > math.MaxInt64-b.InputTokens || a.CachedTokens > math.MaxInt64-b.CachedTokens ||
		a.OutputTokens > math.MaxInt64-b.OutputTokens || a.ToolCalls > math.MaxInt64-b.ToolCalls ||
		a.CostMicros > math.MaxInt64-b.CostMicros || a.VerifierCalls > math.MaxInt64-b.VerifierCalls ||
		a.UnpricedCalls > math.MaxInt64-b.UnpricedCalls {
		return a, api.ErrInvalid
	}
	a.InputTokens += b.InputTokens
	a.CachedTokens += b.CachedTokens
	a.OutputTokens += b.OutputTokens
	a.ToolCalls += b.ToolCalls
	a.CostMicros += b.CostMicros
	a.VerifierCalls += b.VerifierCalls
	a.UnpricedCalls += b.UnpricedCalls
	return a, nil
}

// Only admission can create an edge. The parent comes from the checked lease,
// never from a caller-supplied parent ID or from a session's previous turn.
func (m *Memory) addDescendantsLocked(parent string, count int64) {
	for parent != "" {
		r := m.runs[parent]
		r.SubtreeUsage.ChildRuns += count
		m.runs[parent] = r
		parent = r.ParentRunID
	}
}

func (m *Memory) RecordRunUsage(ctx context.Context, claim Run, operation string, u api.RunUsage) error {
	key, err := receiptKey(claim.ID, operation, u)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	if got, ok := m.usageReceipts[key]; ok {
		if got != u {
			return api.ErrConflict
		}
		return nil
	}
	// Preflight the complete path before publishing any increments.
	pending := make([]Run, 0, 4)
	if r.SelfUsage, err = addUsage(r.SelfUsage, u); err != nil {
		return err
	}
	for {
		if r.SubtreeUsage, err = addUsage(r.SubtreeUsage, u); err != nil {
			return err
		}
		pending = append(pending, r)
		if r.ParentRunID == "" {
			break
		}
		r = m.runs[r.ParentRunID]
	}
	if m.usageReceipts == nil {
		m.usageReceipts = make(map[runUsageKey]api.RunUsage)
	}
	m.usageReceipts[key] = u
	for _, entry := range pending {
		m.runs[entry.ID] = entry
	}
	return nil
}

// Lock from leaf to root, matching the lease fence held by the caller. Adding
// deltas under those locks remains correct after a quorum wakes an ancestor or
// even after that ancestor finishes. Never copy cumulative child totals twice.
func pgRollup(ctx context.Context, tx *sql.Tx, id string, u api.RunUsage) error {
	_, err := tx.ExecContext(ctx, `WITH RECURSIVE ancestors(id,depth) AS (
 SELECT $1::uuid,0
 UNION ALL
 SELECT e.parent_run_id,a.depth+1 FROM ancestors a JOIN agent_run_edges e ON e.child_run_id=a.id
 ), locked AS MATERIALIZED (
 SELECT r.id FROM ancestors a JOIN agent_runs r ON r.id=a.id ORDER BY a.depth FOR NO KEY UPDATE OF r
 )
 UPDATE agent_runs r SET
 self_input_tokens=self_input_tokens+CASE WHEN r.id=$1 THEN $2::bigint ELSE 0 END,
 self_cached_tokens=self_cached_tokens+CASE WHEN r.id=$1 THEN $3::bigint ELSE 0 END,
 self_output_tokens=self_output_tokens+CASE WHEN r.id=$1 THEN $4::bigint ELSE 0 END,
 self_tool_calls=self_tool_calls+CASE WHEN r.id=$1 THEN $5::bigint ELSE 0 END,
 self_cost_micros=self_cost_micros+CASE WHEN r.id=$1 THEN $6::bigint ELSE 0 END,
 self_verifier_calls=self_verifier_calls+CASE WHEN r.id=$1 THEN $7::bigint ELSE 0 END,
 self_unpriced_calls=self_unpriced_calls+CASE WHEN r.id=$1 THEN $8::bigint ELSE 0 END,
 subtree_input_tokens=subtree_input_tokens+$2,
 subtree_cached_tokens=subtree_cached_tokens+$3,
 subtree_output_tokens=subtree_output_tokens+$4,
 subtree_tool_calls=subtree_tool_calls+$5,
 subtree_cost_micros=subtree_cost_micros+$6,
 subtree_verifier_calls=subtree_verifier_calls+$7,
 subtree_unpriced_calls=subtree_unpriced_calls+$8,
 subtree_child_runs=subtree_child_runs+$9
 FROM locked WHERE r.id=locked.id`, id, u.InputTokens, u.CachedTokens, u.OutputTokens, u.ToolCalls, u.CostMicros, u.VerifierCalls, u.UnpricedCalls, u.ChildRuns)
	return pgError(err)
}

func (p *Postgres) RecordRunUsage(ctx context.Context, claim Run, operation string, u api.RunUsage) error {
	key, err := receiptKey(claim.ID, operation, u)
	if err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO agent_run_usage_receipts
 (run_id,operation_digest,input_tokens,cached_tokens,output_tokens,tool_calls,cost_micros,verifier_calls,unpriced_calls)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING`,
		claim.ID, key.operation[:], u.InputTokens, u.CachedTokens, u.OutputTokens, u.ToolCalls, u.CostMicros, u.VerifierCalls, u.UnpricedCalls)
	if err != nil {
		return pgError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		var got api.RunUsage
		err = tx.QueryRowContext(ctx, `SELECT input_tokens,cached_tokens,output_tokens,tool_calls,cost_micros,verifier_calls,unpriced_calls
 FROM agent_run_usage_receipts WHERE run_id=$1 AND operation_digest=$2`, claim.ID, key.operation[:]).Scan(
			&got.InputTokens, &got.CachedTokens, &got.OutputTokens, &got.ToolCalls, &got.CostMicros, &got.VerifierCalls, &got.UnpricedCalls)
		if err != nil {
			return pgError(err)
		}
		if got != u {
			return api.ErrConflict
		}
		return nil
	}
	if err = pgRollup(ctx, tx, claim.ID, u); err != nil {
		return err
	}
	if err = pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return err
	}
	return pgError(tx.Commit())
}
