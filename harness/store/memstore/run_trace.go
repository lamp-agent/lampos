package memstore

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (m *Memory) RecordRunSpan(ctx context.Context, claim contracts.Run) error {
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

func (m *Memory) SwarmTrace(ctx context.Context, claim contracts.Run, group string) (contracts.SwarmObservation, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return contracts.SwarmObservation{}, err
	}
	if _, err := m.leaseLocked(ctx, claim); err != nil {
		return contracts.SwarmObservation{}, err
	}
	g := m.swarmGroups[group]
	if g == nil || g.parent != claim.ID || g.Status == "RUNNING" {
		return contracts.SwarmObservation{}, contracts.ErrNotFound
	}
	var observation contracts.SwarmObservation
	var members []contracts.SwarmMemberTiming
	for _, member := range g.Members {
		child := m.runs[member.RunID]
		if finish, ok := g.completions[member.RunID]; ok {
			members = append(members, finish)
		}
		if child.RunTraceParent != "" {
			observation.Links = append(observation.Links, contracts.TraceLink{TraceParent: child.RunTraceParent, TraceState: child.RunTraceState})
		}
	}
	observation.SwarmTiming = contracts.AnalyzeSwarm(g.createdAt, g.joinedAt, members)
	return observation, nil
}

func (m *Memory) RunTraceNode(ctx context.Context, o api.Scope, id string) (api.TraceNode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return api.TraceNode{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return api.TraceNode{}, contracts.ErrNotFound
	}
	return r.TraceNode(), nil
}

func (m *Memory) TraceTree(ctx context.Context, o api.Scope, id string) (api.TraceTree, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return api.TraceTree{}, err
	}
	actor, err := contracts.TraceActor(ctx, o)
	if err != nil {
		return api.TraceTree{}, err
	}
	root, ok := m.runs[id]
	if !ok || root.Owner != o {
		return api.TraceTree{}, contracts.ErrNotFound
	}
	if !root.TraceActorMatches(actor) {
		return api.TraceTree{}, api.ErrForbidden
	}
	if root.SubtreeUsage.ChildRuns >= contracts.MaxTraceNodes {
		return api.TraceTree{}, api.ErrQuotaExceeded
	}
	tree := api.TraceTree{RootRunID: id, Nodes: []api.TraceNode{root.TraceNode()}}
	included := map[string]bool{id: true}
	groups := contracts.TraceBarriers{}
	for _, child := range m.runOrder {
		r := m.runs[child]
		if !included[r.ParentRunID] || r.Owner != o || r.DotID != root.DotID {
			continue
		}
		if len(tree.Nodes) == contracts.MaxTraceNodes {
			return api.TraceTree{}, api.ErrQuotaExceeded
		}
		if !r.TraceActorMatches(actor) {
			return api.TraceTree{}, api.ErrForbidden
		}
		included[child] = true
		tree.Nodes = append(tree.Nodes, r.TraceNode())
		if g := m.swarmMembers[child]; g != nil {
			groups.Observe(r, g.step, g.createdAt, g.joinedAt, g.completions[r.ID])
		}
	}
	return groups.Apply(tree), nil
}

func (m *Memory) ClaimCostAnomaly(ctx context.Context, o api.Scope, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return false, contracts.ErrNotFound
	}
	if r.CostAnomalyClaimed || !contracts.TerminalRun(r.Status) || r.ParentRunID != "" {
		return false, nil
	}
	r.CostAnomalyClaimed = true
	m.runs[id] = r
	return true, nil
}

// Count the transition once, after committing the new status.
func recordTerminal(ctx context.Context, r contracts.Run) {
	if r.ShouldRecordTerminal() {
		telemetry.RecordRun(ctx, r.AgentID(), r.Origin, string(r.Status))
	}
}
