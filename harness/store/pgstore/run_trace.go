package pgstore

import (
	"context"
	"database/sql"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const traceLease = `r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND r.session_id=$4 AND r.dot_id=$5
	AND r.lease_owner=$6 AND r.lease_epoch=$7 AND r.status='RUNNING' AND r.lease_expires_at>clock_timestamp()`

func (p *Postgres) RecordRunSpan(ctx context.Context, claim contracts.Run) error {
	parent, state := telemetry.Serialize(ctx)
	if parent == "" {
		return nil
	}
	if err := claim.Owner.Validate(); err != nil {
		return err
	}
	result, err := p.db.ExecContext(ctx, `UPDATE agent_runs r SET run_trace_parent=$8,run_trace_state=$9
		FROM users u WHERE u.id=r.user_id AND `+traceLease, claim.ID, contracts.TenantDigest(claim.Owner.TenantID),
		claim.Owner.UserID, claim.SessionID, claim.DotID, claim.LeaseOwner, claim.LeaseEpoch, parent, state)
	if err != nil {
		return pgError(err)
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return contracts.ErrStaleLeaseFence
	}
	return err
}

func (p *Postgres) SwarmTrace(ctx context.Context, claim contracts.Run, group string) (contracts.SwarmObservation, error) {
	if claim.Owner.Validate() != nil || !contracts.ValidID(group) {
		return contracts.SwarmObservation{}, api.ErrInvalid
	}
	rows, err := p.db.QueryContext(ctx, `SELECT child.run_trace_parent, child.run_trace_state,
		g.created_at, g.joined_at, m.target_agent_id, COALESCE(m.completion_order,0), COALESCE(m.barrier_finished_at, g.created_at)
		FROM agent_runs r JOIN users u ON u.id=r.user_id
		JOIN swarm_groups g ON g.parent_run_id=r.id AND g.parent_session_id=r.session_id
		JOIN swarm_members m ON m.swarm_group_id=g.id
		JOIN agent_runs child ON child.id=m.child_run_id AND child.user_id=r.user_id AND child.dot_id=r.dot_id
		WHERE `+traceLease+` AND g.id=$8 AND g.joined_at IS NOT NULL ORDER BY m.position`,
		claim.ID, contracts.TenantDigest(claim.Owner.TenantID), claim.Owner.UserID, claim.SessionID,
		claim.DotID, claim.LeaseOwner, claim.LeaseEpoch, group)
	if err != nil {
		return contracts.SwarmObservation{}, pgError(err)
	}
	defer rows.Close()
	var observation contracts.SwarmObservation
	var members []contracts.SwarmMemberTiming
	var started, joined time.Time
	for rows.Next() {
		var member contracts.SwarmMemberTiming

		var link contracts.TraceLink
		if err := rows.Scan(&link.TraceParent, &link.TraceState, &started, &joined, &member.AgentID, &member.Order, &member.FinishedAt); err != nil {
			return contracts.SwarmObservation{}, pgError(err)
		}
		if member.Order > 0 {
			members = append(members, member)
		}
		if link.TraceParent != "" {
			observation.Links = append(observation.Links, link)
		}
	}
	if err = rows.Err(); err != nil {
		return contracts.SwarmObservation{}, pgError(err)
	}
	if started.IsZero() {
		return contracts.SwarmObservation{}, contracts.ErrNotFound
	}
	observation.SwarmTiming = contracts.AnalyzeSwarm(started, joined, members)
	return observation, nil
}

// Both projections contain metadata and counters only. Do not fetch model
// inputs, checkpoint contents, credentials or trace state for a tree read.
const pgTraceFields = `COALESCE((SELECT parent_run_id::text FROM agent_run_edges WHERE child_run_id=r.id),''),
 r.agent_version,r.delegation_kind,r.allocated_token_budget,r.offloaded_artifact_bytes,r.returned_summary_chars,r.bot_hop_count,
 r.self_input_tokens,r.self_cached_tokens,r.self_output_tokens,r.self_tool_calls,r.self_cost_micros,r.self_verifier_calls,r.self_unpriced_calls,
 r.subtree_input_tokens,r.subtree_cached_tokens,r.subtree_output_tokens,r.subtree_tool_calls,r.subtree_cost_micros,r.subtree_verifier_calls,r.subtree_unpriced_calls,r.subtree_child_runs`

func traceFields(r *contracts.Run) []any {
	a, b := &r.SelfUsage, &r.SubtreeUsage
	return []any{&r.ParentRunID, &r.AgentVersion, &r.DelegationKind, &r.AllocatedTokenBudget, &r.OffloadedArtifactBytes, &r.ReturnedSummaryChars, &r.BotHopCount,
		&a.InputTokens, &a.CachedTokens, &a.OutputTokens, &a.ToolCalls, &a.CostMicros, &a.VerifierCalls, &a.UnpricedCalls,
		&b.InputTokens, &b.CachedTokens, &b.OutputTokens, &b.ToolCalls, &b.CostMicros, &b.VerifierCalls, &b.UnpricedCalls, &b.ChildRuns}
}

const pgTraceNode = `r.id,r.session_id,s.agent_id,r.status,r.created_at,r.updated_at,` + pgTraceFields

func nodeFields(r *contracts.Run) []any {
	return append([]any{&r.ID, &r.SessionID, &r.BoundAgentID, &r.Status, &r.CreatedAt, &r.UpdatedAt}, traceFields(r)...)
}

func (p *Postgres) RunTraceNode(ctx context.Context, o api.Scope, id string) (api.TraceNode, error) {
	if o.Validate() != nil || !contracts.ValidID(id) {
		return api.TraceNode{}, contracts.ErrNotFound
	}
	var r contracts.Run
	err := p.db.QueryRowContext(ctx, `SELECT `+pgTraceNode+` FROM agent_runs r JOIN sessions s ON s.id=r.session_id
 WHERE r.dot_id=(`+pgOwnedDot+`) AND r.id=$3`, contracts.TenantDigest(o.TenantID), o.UserID, id).Scan(nodeFields(&r)...)
	if err != nil {
		return api.TraceNode{}, pgError(err)
	}
	return r.TraceNode(), nil
}

func (p *Postgres) TraceTree(ctx context.Context, o api.Scope, id string) (api.TraceTree, error) {
	if o.Validate() != nil || !contracts.ValidID(id) {
		return api.TraceTree{}, contracts.ErrNotFound
	}
	actor, err := contracts.TraceActor(ctx, o)
	if err != nil {
		return api.TraceTree{}, err
	}
	// Limit recursive expansion before sorting. A single snapshot keeps every
	// child, parent and barrier consistent while other workers add receipts.
	rows, err := p.db.QueryContext(ctx, `WITH RECURSIVE tree(id,dot_id) AS (
 SELECT id,dot_id FROM agent_runs WHERE dot_id=(`+pgOwnedDot+`) AND id=$3
 UNION ALL
 SELECT c.id,c.dot_id FROM tree t JOIN agent_run_edges e ON e.parent_run_id=t.id
 JOIN agent_runs c ON c.id=e.child_run_id AND c.dot_id=t.dot_id
 ), bounded AS MATERIALIZED (SELECT id FROM tree LIMIT $4)
 SELECT `+pgTraceNode+`,g.parent_step_no,g.created_at,g.joined_at,COALESCE(m.completion_order,0),m.barrier_finished_at,
 CASE WHEN $5::text='' THEN true ELSE COALESCE(
 r.input->'participant'->'actor_id'=to_jsonb($5::text) AND
 r.input->'participant'->'actor_type'=to_jsonb($6::text), false) END
 FROM bounded b JOIN agent_runs r ON r.id=b.id JOIN sessions s ON s.id=r.session_id
 LEFT JOIN swarm_members m ON m.child_run_id=r.id LEFT JOIN swarm_groups g ON g.id=m.swarm_group_id
 ORDER BY r.enqueue_no`, contracts.TenantDigest(o.TenantID), o.UserID, id, contracts.MaxTraceNodes+1, actor.ActorID, actor.ActorType)
	if err != nil {
		return api.TraceTree{}, pgError(err)
	}
	defer rows.Close()
	tree := api.TraceTree{RootRunID: id}
	groups := contracts.TraceBarriers{}
	for rows.Next() {
		if len(tree.Nodes) == contracts.MaxTraceNodes {
			return api.TraceTree{}, api.ErrQuotaExceeded
		}
		var r contracts.Run
		var step sql.NullInt64
		var created, joined, finished sql.NullTime
		var order int
		var permitted bool
		if err = rows.Scan(append(nodeFields(&r), &step, &created, &joined, &order, &finished, &permitted)...); err != nil {
			return api.TraceTree{}, pgError(err)
		}
		tree.Nodes = append(tree.Nodes, r.TraceNode())
		if !permitted {
			return api.TraceTree{}, api.ErrForbidden
		}
		groups.Observe(r, int(step.Int64), created.Time, joined.Time, contracts.SwarmMemberTiming{Order: order, AgentID: r.BoundAgentID, FinishedAt: finished.Time})
	}
	if err = rows.Err(); err != nil {
		return api.TraceTree{}, pgError(err)
	}
	if len(tree.Nodes) == 0 {
		return api.TraceTree{}, contracts.ErrNotFound
	}
	return groups.Apply(tree), nil
}

func (p *Postgres) ClaimCostAnomaly(ctx context.Context, o api.Scope, id string) (bool, error) {
	if o.Validate() != nil || !contracts.ValidID(id) {
		return false, contracts.ErrNotFound
	}
	res, err := p.db.ExecContext(ctx, `UPDATE agent_runs r SET cost_anomaly_claimed=true
 WHERE r.dot_id=(`+pgOwnedDot+`) AND r.id=$3 AND NOT r.cost_anomaly_claimed
 AND r.status IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')
 AND NOT EXISTS (SELECT 1 FROM agent_run_edges WHERE child_run_id=r.id)`, contracts.TenantDigest(o.TenantID), o.UserID, id)
	if err != nil {
		return false, pgError(err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// Count the transition once, after committing the new status.
func recordTerminal(ctx context.Context, r contracts.Run) {
	if r.ShouldRecordTerminal() {
		telemetry.RecordRun(ctx, r.AgentID(), r.Origin, string(r.Status))
	}
}
