package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const maxTraceNodes = 1024

// Both projections contain metadata and counters only. Do not fetch model
// inputs, checkpoint contents, credentials or trace state for a tree read.
const pgTraceFields = `COALESCE((SELECT parent_run_id::text FROM agent_run_edges WHERE child_run_id=r.id),''),
 r.agent_version,r.delegation_kind,r.allocated_token_budget,r.offloaded_artifact_bytes,r.returned_summary_chars,r.bot_hop_count,
 r.self_input_tokens,r.self_cached_tokens,r.self_output_tokens,r.self_tool_calls,r.self_cost_micros,r.self_verifier_calls,r.self_unpriced_calls,
 r.subtree_input_tokens,r.subtree_cached_tokens,r.subtree_output_tokens,r.subtree_tool_calls,r.subtree_cost_micros,r.subtree_verifier_calls,r.subtree_unpriced_calls,r.subtree_child_runs`

func (r *Run) traceFields() []any {
	a, b := &r.SelfUsage, &r.SubtreeUsage
	return []any{&r.ParentRunID, &r.AgentVersion, &r.DelegationKind, &r.AllocatedTokenBudget, &r.OffloadedArtifactBytes, &r.ReturnedSummaryChars, &r.BotHopCount,
		&a.InputTokens, &a.CachedTokens, &a.OutputTokens, &a.ToolCalls, &a.CostMicros, &a.VerifierCalls, &a.UnpricedCalls,
		&b.InputTokens, &b.CachedTokens, &b.OutputTokens, &b.ToolCalls, &b.CostMicros, &b.VerifierCalls, &b.UnpricedCalls, &b.ChildRuns}
}

const pgTraceNode = `r.id,r.session_id,s.agent_id,r.status,r.created_at,r.updated_at,` + pgTraceFields

func (r *Run) nodeFields() []any {
	return append([]any{&r.ID, &r.SessionID, &r.agentID, &r.Status, &r.CreatedAt, &r.UpdatedAt}, r.traceFields()...)
}

func (r *Run) traceNode() api.TraceNode {
	return api.TraceNode{RunID: r.ID, ParentRunID: r.ParentRunID, SessionID: r.SessionID, AgentID: r.agentID,
		AgentVersion: r.AgentVersion, Status: string(r.Status), DelegationKind: r.DelegationKind,
		AllocatedTokenBudget: r.AllocatedTokenBudget, OffloadedArtifactBytes: r.OffloadedArtifactBytes,
		ReturnedSummaryChars: r.ReturnedSummaryChars, BotHopCount: r.BotHopCount, CreatedAt: r.CreatedAt.UTC(), UpdatedAt: r.UpdatedAt.UTC(),
		SelfUsage: r.SelfUsage, SubtreeUsage: r.SubtreeUsage}
}

func (m *Memory) RunTraceNode(ctx context.Context, o api.Scope, id string) (api.TraceNode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return api.TraceNode{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return api.TraceNode{}, ErrNotFound
	}
	return r.traceNode(), nil
}

func (p *Postgres) RunTraceNode(ctx context.Context, o api.Scope, id string) (api.TraceNode, error) {
	if o.Validate() != nil || !validID(id) {
		return api.TraceNode{}, ErrNotFound
	}
	var r Run
	err := p.db.QueryRowContext(ctx, `SELECT `+pgTraceNode+` FROM agent_runs r JOIN sessions s ON s.id=r.session_id
 WHERE r.dot_id=(`+pgOwnedDot+`) AND r.id=$3`, tenantDigest(o.TenantID), o.UserID, id).Scan(r.nodeFields()...)
	if err != nil {
		return api.TraceNode{}, pgError(err)
	}
	return r.traceNode(), nil
}

// Track the latest completed barrier per coordinator. Completion order is
// recorded under the barrier lock independently of row or admission order.
type traceBarrier struct {
	step            int
	created, joined time.Time
	members         []SwarmMemberTiming
}
type traceBarriers map[string]*traceBarrier

func (groups traceBarriers) observe(r Run, step int, created, joined time.Time, finish SwarmMemberTiming) {
	if joined.IsZero() || r.ParentRunID == "" {
		return
	}
	group := groups[r.ParentRunID]
	if group == nil || group.step < step {
		group = &traceBarrier{step: step, created: created, joined: joined}
		groups[r.ParentRunID] = group
	}
	if group.step == step && finish.Order > 0 {
		group.members = append(group.members, finish)
	}
}

func (groups traceBarriers) apply(tree api.TraceTree) api.TraceTree {
	for i := range tree.Nodes {
		n := &tree.Nodes[i]
		if g := groups[n.RunID]; g != nil {
			t := AnalyzeSwarm(g.created, g.joined, g.members)
			n.BarrierWaitMS, n.FastestMemberMS, n.SlowestStragglerMS, n.StragglerAgentID = t.BarrierWaitMS, t.FastestMemberMS, t.SlowestStragglerMS, t.StragglerAgentID
		}
	}
	return tree
}

// App totals disclose descendant usage even if the child rows were hidden.
// Require the authenticated initiating speaker for the entire snapshot. Read
// from the original input even for quarantined runs, never from a public Run.
func traceActor(ctx context.Context, o api.Scope) (api.Participant, error) {
	if !strings.HasPrefix(o.TenantID, "app.") {
		return api.Participant{}, nil
	}
	a, ok := api.InitiatingParticipant(ctx)
	if !ok || !api.ValidExternalID(a.ActorID) || (a.ActorType != "HUMAN" && a.ActorType != "AGENT" && a.ActorType != "SYSTEM") {
		return api.Participant{}, api.ErrForbidden
	}
	return a, nil
}

func (r *Run) traceActorMatches(actor api.Participant) bool {
	if actor.ActorID == "" {
		return true
	}
	var input struct {
		Participant struct {
			ID   string `json:"actor_id"`
			Type string `json:"actor_type"`
		} `json:"participant"`
	}
	return json.Unmarshal(r.Input, &input) == nil && input.Participant.ID == actor.ActorID && input.Participant.Type == actor.ActorType
}

func (m *Memory) TraceTree(ctx context.Context, o api.Scope, id string) (api.TraceTree, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return api.TraceTree{}, err
	}
	actor, err := traceActor(ctx, o)
	if err != nil {
		return api.TraceTree{}, err
	}
	root, ok := m.runs[id]
	if !ok || root.Owner != o {
		return api.TraceTree{}, ErrNotFound
	}
	if !root.traceActorMatches(actor) {
		return api.TraceTree{}, api.ErrForbidden
	}
	if root.SubtreeUsage.ChildRuns >= maxTraceNodes {
		return api.TraceTree{}, api.ErrQuotaExceeded
	}
	tree := api.TraceTree{RootRunID: id, Nodes: []api.TraceNode{root.traceNode()}}
	included := map[string]bool{id: true}
	groups := traceBarriers{}
	for _, child := range m.runOrder {
		r := m.runs[child]
		if !included[r.ParentRunID] || r.Owner != o || r.DotID != root.DotID {
			continue
		}
		if len(tree.Nodes) == maxTraceNodes {
			return api.TraceTree{}, api.ErrQuotaExceeded
		}
		if !r.traceActorMatches(actor) {
			return api.TraceTree{}, api.ErrForbidden
		}
		included[child] = true
		tree.Nodes = append(tree.Nodes, r.traceNode())
		if g := m.swarmMembers[child]; g != nil {
			groups.observe(r, g.step, g.createdAt, g.joinedAt, g.completions[r.ID])
		}
	}
	return groups.apply(tree), nil
}

func (p *Postgres) TraceTree(ctx context.Context, o api.Scope, id string) (api.TraceTree, error) {
	if o.Validate() != nil || !validID(id) {
		return api.TraceTree{}, ErrNotFound
	}
	actor, err := traceActor(ctx, o)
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
 ORDER BY r.enqueue_no`, tenantDigest(o.TenantID), o.UserID, id, maxTraceNodes+1, actor.ActorID, actor.ActorType)
	if err != nil {
		return api.TraceTree{}, pgError(err)
	}
	defer rows.Close()
	tree := api.TraceTree{RootRunID: id}
	groups := traceBarriers{}
	for rows.Next() {
		if len(tree.Nodes) == maxTraceNodes {
			return api.TraceTree{}, api.ErrQuotaExceeded
		}
		var r Run
		var step sql.NullInt64
		var created, joined, finished sql.NullTime
		var order int
		var permitted bool
		if err = rows.Scan(append(r.nodeFields(), &step, &created, &joined, &order, &finished, &permitted)...); err != nil {
			return api.TraceTree{}, pgError(err)
		}
		tree.Nodes = append(tree.Nodes, r.traceNode())
		if !permitted {
			return api.TraceTree{}, api.ErrForbidden
		}
		groups.observe(r, int(step.Int64), created.Time, joined.Time, SwarmMemberTiming{Order: order, AgentID: r.agentID, FinishedAt: finished.Time})
	}
	if err = rows.Err(); err != nil {
		return api.TraceTree{}, pgError(err)
	}
	if len(tree.Nodes) == 0 {
		return api.TraceTree{}, ErrNotFound
	}
	return groups.apply(tree), nil
}

func (m *Memory) ClaimCostAnomaly(ctx context.Context, o api.Scope, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return false, ErrNotFound
	}
	if r.costAnomalyClaimed || !terminalRun(r.Status) || r.ParentRunID != "" {
		return false, nil
	}
	r.costAnomalyClaimed = true
	m.runs[id] = r
	return true, nil
}

func (p *Postgres) ClaimCostAnomaly(ctx context.Context, o api.Scope, id string) (bool, error) {
	if o.Validate() != nil || !validID(id) {
		return false, ErrNotFound
	}
	res, err := p.db.ExecContext(ctx, `UPDATE agent_runs r SET cost_anomaly_claimed=true
 WHERE r.dot_id=(`+pgOwnedDot+`) AND r.id=$3 AND NOT r.cost_anomaly_claimed
 AND r.status IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')
 AND NOT EXISTS (SELECT 1 FROM agent_run_edges WHERE child_run_id=r.id)`, tenantDigest(o.TenantID), o.UserID, id)
	if err != nil {
		return false, pgError(err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}
