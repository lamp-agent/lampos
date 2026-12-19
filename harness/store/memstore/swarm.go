package memstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type swarmMember struct {
	TaskKey   string              `json:"task_key"`
	AgentID   string              `json:"target_agent_id"`
	SessionID string              `json:"child_session_id"`
	RunID     string              `json:"child_run_id"`
	MaxTokens int64               `json:"max_token_budget"`
	Status    contracts.RunStatus `json:"status"`
	Summary   string              `json:"summary_text"`
	DetailURI string              `json:"detail_artifact_uri"`
}

type memorySwarm struct {
	completions         map[string]contracts.SwarmMemberTiming
	createdAt, joinedAt time.Time
	ID                  string        `json:"swarm_group_id"`
	ToolCallID          string        `json:"parent_tool_call_id"`
	Policy              string        `json:"join_policy"`
	Quorum              int           `json:"quorum_count"`
	Status              string        `json:"status"`
	Timeout             time.Time     `json:"timeout_at"`
	Members             []swarmMember `json:"members"`
	parent              string
	step                int
}

func (m *Memory) IsSwarmMember(ctx context.Context, o api.Scope, id string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	r, ok := m.runs[id]
	return ok && r.Owner == o && m.swarmMembers[id] != nil, nil
}

func (m *Memory) StartSwarm(ctx context.Context, parent contracts.Run, q contracts.SwarmRequest) error {
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	if err := q.Validate(parent, defcon.Current().Fanout(64)); err != nil {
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
		limits, err := contracts.ChildLimits(ctx)
		if err != nil {
			return err
		}
		tenants, _ := m.dispatchUsageLocked(ctx)
		if limits.Workers > 0 && tenants[parent.Owner.TenantID].Waiting+len(q.Children) > limits.Waiting {
			return fmt.Errorf("%w: dispatch capacity", api.ErrConflict)
		}
		g := &memorySwarm{ID: q.GroupID, ToolCallID: q.ToolCallID, parent: r.ID, step: r.CheckpointStep, Policy: q.Policy, Quorum: q.Quorum, Status: "RUNNING", Timeout: q.TimeoutAt}
		for _, c := range q.Children {
			if agents[session.AgentID].Version.Version != q.ParentVersion() {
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
			return contracts.ErrStaleLeaseFence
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
			child.InheritTaint(ctx, r.TaintState)
			child.TraceParent, child.TraceState = traceParent, traceState
			child.Delegated = true
			child.DispatchLimit = limits.Workers
			child.CreatedAt = time.Now().UTC()
			m.runOrder = append(m.runOrder, child.ID)
			m.swarmMembers[child.ID] = g
			m.storeStatusLocked(child)
			g.Members = append(g.Members, swarmMember{TaskKey: c.TaskKey, AgentID: c.Session.AgentID, SessionID: c.Session.ID, RunID: child.ID, MaxTokens: c.MaxTokens, Status: contracts.RunQueued})
		}
		r.Status = contracts.RunWaitingSubagents
		r.Checkpoint = bytes.Clone(q.Checkpoint)
		r.ProjectCheckpoint()
		r.CheckpointStep++
		r.LeaseOwner = ""
		r.LeaseExpiresAt = time.Time{}
		m.storeStatusLocked(r)
		m.addDescendantsLocked(r.ID, int64(len(q.Children)))
		raw, _ := json.Marshal(g)
		m.streamLocked(r, contracts.RunEvent{Type: "swarm.updated", Data: raw})
		return nil
	})
}

func (m *Memory) resolveSwarmLocked(g *memorySwarm) bool {
	if g.Status != "RUNNING" {
		return false
	}
	done, succeeded := 0, 0
	for _, c := range g.Members {
		if contracts.TerminalRun(c.Status) {
			done++
		}
		if c.Status == contracts.RunCompleted || c.Status == contracts.RunCompletedSuppressed {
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
	m.streamLocked(parent, contracts.RunEvent{Type: "swarm.updated", Data: raw})
	if g.Status == "RUNNING" || parent.Status != contracts.RunWaitingSubagents || parent.CheckpointStep != g.step+1 {
		return false
	}
	var cp map[string]json.RawMessage
	_ = json.Unmarshal(parent.Checkpoint, &cp)
	cp["swarm_result"] = raw
	parent.Checkpoint, _ = json.Marshal(cp)
	parent.Status = contracts.RunQueued
	m.storeStatusLocked(parent)
	return true
}

func (m *Memory) swarmTransitionLocked(r contracts.Run) {
	if g := m.swarmMembers[r.ID]; g != nil {
		for i := range g.Members {
			if g.Members[i].RunID == r.ID {
				if g.Status == "RUNNING" && contracts.TerminalRun(r.Status) && !contracts.TerminalRun(g.Members[i].Status) {
					if g.completions == nil {
						g.completions = make(map[string]contracts.SwarmMemberTiming)
					}
					g.completions[r.ID] = contracts.SwarmMemberTiming{AgentID: g.Members[i].AgentID, Order: len(g.completions) + 1, FinishedAt: time.Now().UTC()}
				}
				g.Members[i].Status = r.Status
				m.resolveSwarmLocked(g)
				return
			}
		}
	}
}

func (m *Memory) recordSwarmOutputLocked(r contracts.Run, step contracts.RunStep) error {
	if err := contracts.ValidateSwarmOutput(step); err != nil {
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
	if g == nil || !contracts.TerminalRun(step.Status) {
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
		if g.Status == "RUNNING" && !time.Now().Before(g.Timeout) && contracts.MayWorkFor(ctx, m.runs[g.parent].Owner) {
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
