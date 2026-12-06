package store

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// RunTraceStore keeps worker span identities separate from the stable
// admission parent. The resumed parent reads the last invocation of each
// started child in barrier order, even when a different replica finishes it.
type RunTraceStore interface {
	RecordRunSpan(context.Context, Run) error
	SwarmTrace(context.Context, Run, string) (SwarmObservation, error)
}

type SwarmObservation struct {
	Links []TraceLink
	SwarmTiming
}

type SwarmTiming struct {
	BarrierWaitMS, FastestMemberMS, SlowestStragglerMS int64
	StragglerAgentID                                   string
}

type SwarmMemberTiming struct {
	Order      int
	AgentID    string
	FinishedAt time.Time
}

// AnalyzeSwarm identifies members by the order in which their terminal
// transitions entered the barrier. Wall clocks can jump in either direction,
// so timestamps measure elapsed time but never decide membership or order.
func AnalyzeSwarm(started, joined time.Time, members []SwarmMemberTiming) SwarmTiming {
	if started.IsZero() || joined.IsZero() {
		return SwarmTiming{}
	}
	timing := SwarmTiming{BarrierWaitMS: max(0, joined.Sub(started).Milliseconds())}
	var first, last SwarmMemberTiming
	for _, member := range members {
		if member.Order <= 0 {
			continue
		}
		if first.Order == 0 || member.Order < first.Order {
			first = member
		}
		if member.Order > last.Order {
			last = member
		}
	}
	if last.Order > 0 {
		elapsed := func(t time.Time) int64 { return min(timing.BarrierWaitMS, max(0, t.Sub(started).Milliseconds())) }
		timing.FastestMemberMS = elapsed(first.FinishedAt)
		timing.SlowestStragglerMS = max(timing.FastestMemberMS, elapsed(last.FinishedAt))
		timing.StragglerAgentID = last.AgentID
	}
	return timing
}

type TraceLink struct {
	TraceParent string
	TraceState  string
}

func (r Run) InvocationTrace() (string, string) {
	if r.RunTraceParent != "" {
		return r.RunTraceParent, r.RunTraceState
	}
	return r.TraceParent, r.TraceState
}

// Call only after the transition commits. Replayed reads and stale workers
// must not count a terminal transition again.
func (r Run) recordTerminal(ctx context.Context) {
	if terminalRun(r.Status) && liveAccounting(r.Owner) {
		telemetry.RecordRun(ctx, r.agentID, r.Origin, string(r.Status))
	}
}

func (m *Memory) RecordRunSpan(ctx context.Context, claim Run) error {
	parent, state := telemetry.Serialize(ctx)
	if parent == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	r.RunTraceParent, r.RunTraceState = parent, state
	m.runs[r.ID] = r
	return nil
}

func (m *Memory) SwarmTrace(ctx context.Context, claim Run, group string) (SwarmObservation, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return SwarmObservation{}, err
	}
	if _, err := m.leaseLocked(ctx, claim); err != nil {
		return SwarmObservation{}, err
	}
	g := m.swarmGroups[group]
	if g == nil || g.parent != claim.ID || g.Status == "RUNNING" {
		return SwarmObservation{}, ErrNotFound
	}
	var observation SwarmObservation
	var members []SwarmMemberTiming
	for _, member := range g.Members {
		child := m.runs[member.RunID]
		if finish, ok := g.completions[member.RunID]; ok {
			members = append(members, finish)
		}
		if child.RunTraceParent != "" {
			observation.Links = append(observation.Links, TraceLink{child.RunTraceParent, child.RunTraceState})
		}
	}
	observation.SwarmTiming = AnalyzeSwarm(g.createdAt, g.joinedAt, members)
	return observation, nil
}

const traceLease = `r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND r.session_id=$4 AND r.dot_id=$5
	AND r.lease_owner=$6 AND r.lease_epoch=$7 AND r.status='RUNNING' AND r.lease_expires_at>clock_timestamp()`

func (p *Postgres) RecordRunSpan(ctx context.Context, claim Run) error {
	parent, state := telemetry.Serialize(ctx)
	if parent == "" {
		return nil
	}
	if err := claim.Owner.Validate(); err != nil {
		return err
	}
	result, err := p.db.ExecContext(ctx, `UPDATE agent_runs r SET run_trace_parent=$8,run_trace_state=$9
		FROM users u WHERE u.id=r.user_id AND `+traceLease, claim.ID, tenantDigest(claim.Owner.TenantID),
		claim.Owner.UserID, claim.SessionID, claim.DotID, claim.LeaseOwner, claim.LeaseEpoch, parent, state)
	if err != nil {
		return pgError(err)
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrStaleLeaseFence
	}
	return err
}

func (p *Postgres) SwarmTrace(ctx context.Context, claim Run, group string) (SwarmObservation, error) {
	if claim.Owner.Validate() != nil || !validID(group) {
		return SwarmObservation{}, api.ErrInvalid
	}
	rows, err := p.db.QueryContext(ctx, `SELECT child.run_trace_parent, child.run_trace_state,
		g.created_at, g.joined_at, m.target_agent_id, COALESCE(m.completion_order,0), COALESCE(m.barrier_finished_at, g.created_at)
		FROM agent_runs r JOIN users u ON u.id=r.user_id
		JOIN swarm_groups g ON g.parent_run_id=r.id AND g.parent_session_id=r.session_id
		JOIN swarm_members m ON m.swarm_group_id=g.id
		JOIN agent_runs child ON child.id=m.child_run_id AND child.user_id=r.user_id AND child.dot_id=r.dot_id
		WHERE `+traceLease+` AND g.id=$8 AND g.joined_at IS NOT NULL ORDER BY m.position`,
		claim.ID, tenantDigest(claim.Owner.TenantID), claim.Owner.UserID, claim.SessionID,
		claim.DotID, claim.LeaseOwner, claim.LeaseEpoch, group)
	if err != nil {
		return SwarmObservation{}, pgError(err)
	}
	defer rows.Close()
	var observation SwarmObservation
	var members []SwarmMemberTiming
	var started, joined time.Time
	for rows.Next() {
		var member SwarmMemberTiming

		var link TraceLink
		if err := rows.Scan(&link.TraceParent, &link.TraceState, &started, &joined, &member.AgentID, &member.Order, &member.FinishedAt); err != nil {
			return SwarmObservation{}, pgError(err)
		}
		if member.Order > 0 {
			members = append(members, member)
		}
		if link.TraceParent != "" {
			observation.Links = append(observation.Links, link)
		}
	}
	if err = rows.Err(); err != nil {
		return SwarmObservation{}, pgError(err)
	}
	if started.IsZero() {
		return SwarmObservation{}, ErrNotFound
	}
	observation.SwarmTiming = AnalyzeSwarm(started, joined, members)
	return observation, nil
}
