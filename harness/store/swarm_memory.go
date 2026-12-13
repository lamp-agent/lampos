package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (m *Memory) IsSwarmMember(ctx context.Context, o api.Scope, id string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	r, ok := m.runs[id]
	return ok && r.Owner == o && m.swarmMembers[id] != nil, nil
}
func (m *Memory) StartSwarm(ctx context.Context, parent Run, q SwarmRequest) error {
	if err := q.validate(parent); err != nil {
		return err
	}
	session, err := m.Get(ctx, parent.Owner, parent.SessionID)
	if err != nil {
		return err
	}
	ids := []string{session.AgentID}
	for _, c := range q.Children {
		if !slices.Contains(ids, c.Session.AgentReference()) {
			ids = append(ids, c.Session.AgentReference())
		}
	}
	return m.AgentRegistry().WithInstalledAgents(ctx, parent.Owner, ids, func(agents map[string]registry.Snapshot) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		r, err := m.leaseLocked(ctx, parent)
		if err != nil {
			return err
		}
		if r.CheckpointStep != parent.CheckpointStep || m.swarmGroups[q.GroupID] != nil {
			return fmt.Errorf("%w: swarm already started or parent advanced", api.ErrConflict)
		}
		limits, err := childLimits(ctx)
		if err != nil {
			return err
		}
		tenants, _ := m.dispatchUsageLocked(ctx)
		if limits.workers > 0 && tenants[parent.Owner.TenantID].waiting+len(q.Children) > limits.waiting {
			return fmt.Errorf("%w: dispatch capacity", api.ErrConflict)
		}
		g := &memorySwarm{ID: q.GroupID, ToolCallID: q.ToolCallID, parent: r.ID, step: r.CheckpointStep, Policy: q.Policy, Quorum: q.Quorum, Status: "RUNNING", Timeout: q.TimeoutAt}
		for _, c := range q.Children {
			if agents[session.AgentID].Version.Version != q.parentVersion {
				return api.ErrConflict
			}
			if e, ok := m.byEvent[c.Session.SpawnedFromEventID]; !ok || e.Role != api.User || e.SessionID != parent.SessionID {
				return api.ErrForbidden
			}
			snapshot := agents[c.Session.AgentReference()]
			if snapshot.Definition.Archetype != registry.TaskSpecialist || !registry.GrantsHandoff(agents[session.AgentID].Version.HandoffAgentIDs, c.Session.AgentID, c.Session.SpecialistVersion) ||
				c.Session.AppID != session.AppID {
				return api.ErrForbidden
			}
			if snapshot.Version.Version != c.Session.AgentVersion || m.sessions[c.Session.ID] != nil || m.runs[c.Run.ID].ID != "" {
				return fmt.Errorf("%w: conflicting child session/run or changed version (%d/%d)", api.ErrConflict, snapshot.Version.Version, c.Session.AgentVersion)
			}
		}
		for i, c := range q.Children {
			if err := m.createTaskLocked(c.Session); err != nil {
				for _, prior := range q.Children[:i] {
					delete(m.sessions, prior.Session.ID)
				}
				return err
			}
		}
		if err := ctx.Err(); err != nil || !time.Now().Before(r.LeaseExpiresAt) {
			for _, c := range q.Children {
				delete(m.sessions, c.Session.ID)
			}
			if err != nil {
				return err
			}
			return ErrStaleLeaseFence
		}
		if m.swarmMembers == nil {
			m.swarmMembers = make(map[string]*memorySwarm)
			m.swarmGroups = make(map[string]*memorySwarm)
		}
		g.createdAt = time.Now().UTC()
		m.swarmGroups[q.GroupID] = g
		traceParent, traceState := telemetry.Serialize(ctx)
		for _, c := range q.Children {
			child := c.Run
			child.ParentRunID = r.ID
			child.inheritTaint(ctx, r.TaintState)
			child.TraceParent, child.TraceState = traceParent, traceState
			child.delegated = true
			child.dispatchLimit = limits.workers
			child.CreatedAt = time.Now().UTC()
			m.runOrder = append(m.runOrder, child.ID)
			m.swarmMembers[child.ID] = g
			m.storeStatusLocked(child)
			g.Members = append(g.Members, swarmMember{TaskKey: c.TaskKey, AgentID: c.Session.AgentID, SessionID: c.Session.ID, RunID: child.ID, MaxTokens: c.MaxTokens, Status: RunQueued})
		}
		r.Status = RunWaitingSubagents
		r.Checkpoint = bytes.Clone(q.Checkpoint)
		r.projectCheckpoint()
		r.CheckpointStep++
		r.LeaseOwner = ""
		r.LeaseExpiresAt = time.Time{}
		m.storeStatusLocked(r)
		m.addDescendantsLocked(r.ID, int64(len(q.Children)))
		raw, _ := json.Marshal(g)
		m.streamLocked(r, RunEvent{Type: "swarm.updated", Data: raw})
		return nil
	})
}
func (m *Memory) resolveSwarmLocked(g *memorySwarm) bool {
	if g.Status != "RUNNING" {
		return false
	}
	done, succeeded := 0, 0
	for _, c := range g.Members {
		if terminalRun(c.Status) {
			done++
		}
		if c.Status == RunCompleted || c.Status == RunCompletedSuppressed {
			succeeded++
		}
	}
	if !time.Now().Before(g.Timeout) {
		g.Status = "TIMED_OUT"
	} else if done == len(g.Members) || g.Policy == "QUORUM" && succeeded >= g.Quorum {
		g.Status = "COMPLETED"
	}
	if g.Status != "RUNNING" {
		g.joinedAt = time.Now().UTC()
	}
	parent := m.runs[g.parent]
	raw, _ := json.Marshal(g)
	m.streamLocked(parent, RunEvent{Type: "swarm.updated", Data: raw})
	if g.Status == "RUNNING" || parent.Status != RunWaitingSubagents || parent.CheckpointStep != g.step+1 {
		return false
	}
	var cp map[string]json.RawMessage
	_ = json.Unmarshal(parent.Checkpoint, &cp)
	cp["swarm_result"] = raw
	parent.Checkpoint, _ = json.Marshal(cp)
	parent.Status = RunQueued
	m.storeStatusLocked(parent)
	return true
}
func (m *Memory) swarmTransitionLocked(r Run) {
	if g := m.swarmMembers[r.ID]; g != nil {
		for i := range g.Members {
			if g.Members[i].RunID == r.ID {
				if g.Status == "RUNNING" && terminalRun(r.Status) && !terminalRun(g.Members[i].Status) {
					if g.completions == nil {
						g.completions = make(map[string]SwarmMemberTiming)
					}
					g.completions[r.ID] = SwarmMemberTiming{AgentID: g.Members[i].AgentID, Order: len(g.completions) + 1, FinishedAt: time.Now().UTC()}
				}
				g.Members[i].Status = r.Status
				m.resolveSwarmLocked(g)
				return
			}
		}
	}
}
func (m *Memory) recordSwarmOutputLocked(r Run, step RunStep) error {
	if err := validateSwarmOutput(step); err != nil {
		return err
	}
	if step.DelegatedDetailBytes != 0 || step.DelegatedSummaryChars != 0 {
		if !api.IsSystemAgentID(r.AgentID()) || r.ParentSessionID == "" || m.swarmMembers[r.ID] != nil {
			return api.ErrInvalid
		}
		return nil
	}
	if step.SwarmSummary == "" && step.SwarmDetailURI == "" {
		return nil
	}
	g := m.swarmMembers[r.ID]
	if g == nil || !terminalRun(step.Status) {
		return api.ErrInvalid
	}
	for i := range g.Members {
		if g.Members[i].RunID == r.ID {
			g.Members[i].Summary = step.SwarmSummary
			g.Members[i].DetailURI = step.SwarmDetailURI
			return nil
		}
	}
	return api.ErrInvalid
}
func (m *Memory) expireSwarmsLocked(ctx context.Context, limit int) int {
	woken, processed := 0, 0
	for _, g := range m.swarmGroups {
		if processed >= limit {
			break
		}
		if g.Status == "RUNNING" && !time.Now().Before(g.Timeout) && mayWorkFor(ctx, m.runs[g.parent].Owner) {
			processed++
			if m.resolveSwarmLocked(g) {
				woken++
			}
		}
	}
	return woken
}
func (m *Memory) ExpireSwarms(ctx context.Context, limit int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return m.expireSwarmsLocked(ctx, limit), nil
}
