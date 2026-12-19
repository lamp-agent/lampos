package memstore

import (
	"context"
	"encoding/json"
	"slices"
	"sort"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func missionBucket(s contracts.RunStatus) int {
	if s == contracts.RunWaitingApproval || s == contracts.RunWaitingUserInput {
		return 0
	}
	if contracts.TerminalRun(s) {
		return 2
	}
	return 1
}

func missionBefore(a, b contracts.MissionKey) bool {
	if a.Bucket != b.Bucket {
		return a.Bucket < b.Bucket
	}
	if !a.Created.Equal(b.Created) {
		return a.Created.After(b.Created)
	}
	return a.ID > b.ID
}

type missionUsage struct{ spent, last int64 }

func (m *Memory) missionMeter(r contracts.Run, e contracts.RunEvent) {
	if e.Type != "model.started" && e.Type != "model.usage" {
		return
	}
	if m.missionUsage == nil {
		m.missionUsage = map[string]missionUsage{}
	}
	u := m.missionUsage[r.ID]
	if e.Type == "model.started" {
		u.last = 0
	} else {
		var d struct {
			Usage struct{ InputTokens, OutputTokens int64 }
		}
		if json.Unmarshal(e.Data, &d) != nil {
			return
		}
		sum := d.Usage.InputTokens + d.Usage.OutputTokens
		if sum > u.last {
			u.spent += sum - u.last
			u.last = sum
		}
	}
	m.missionUsage[r.ID] = u
}

func (m *Memory) Mission(ctx context.Context, q contracts.MissionQuery) (contracts.MissionSnapshot, error) {
	after, err := q.Key()
	if err != nil {
		return contracts.MissionSnapshot{}, err
	}
	if err = ctx.Err(); err != nil {
		return contracts.MissionSnapshot{}, err
	}
	// Take canonical identities before consulting the registry to preserve its
	// lock order. Recheck source visibility below while projecting the fleet.
	m.mu.RLock()
	var system []harness.Session
	for _, h := range m.sessions {
		if !h.archived && h.session.Owner == q.Owner && h.session.AppID == q.App && api.IsSystemAgentID(h.session.AgentID) {
			system = append(system, copySession(h.session))
		}
	}
	m.mu.RUnlock()
	authorized := make(map[string]string, len(system))
	for _, child := range system {
		source, e := contracts.AuthorizeSystemDelegation(ctx, m, m.AgentRegistry(), child)
		if e == nil && (q.App == "" || slices.Contains(q.Allowed, source.AgentID)) {
			authorized[child.ID] = source.ID
		}
	}
	if err = ctx.Err(); err != nil {
		return contracts.MissionSnapshot{}, err
	}
	m.mu.RLock()
	visible := func(sid, agent string) bool {
		if !api.IsSystemAgentID(agent) {
			return q.App == "" || slices.Contains(q.Allowed, agent)
		}
		parent := m.sessions[authorized[sid]]
		child := m.sessions[sid]
		if parent == nil || parent.archived || child == nil || child.archived {
			return false
		}
		event, ok := m.byEvent[child.session.SpawnedFromEventID]
		return ok && event.SessionID == parent.session.ID && parent.includes(parent.session.ActiveHead(), event.Seq)
	}
	var rows []contracts.MissionRow
	for _, run := range m.runs {
		if run.Owner != q.Owner || run.Origin != contracts.OriginUserTurn {
			continue
		}
		h := m.sessions[run.SessionID]
		if h == nil || h.archived || h.session.AppID != q.App {
			continue
		}
		s := h.session
		if !visible(s.ID, s.AgentID) {
			continue
		}
		if q.App != "" {
			p := contracts.ContentOf(run).Participant
			if p == nil || p.ActorID != q.Actor || q.ActorType != "" && p.ActorType != q.ActorType {
				continue
			}
			room := h
			for depth := 0; room != nil && !room.archived && room.session.ExternalSessionKey == "" && depth < 32; depth++ {
				room = m.sessions[room.session.ParentSessionID]
			}
			if room == nil || room.archived || room.session.Owner != q.Owner || room.session.AppID != q.App || room.session.ExternalSessionKey == "" || !slices.Contains(q.Allowed, room.session.AgentID) || q.Room != "" && q.Room != room.session.ExternalSessionKey {
				continue
			}
		}
		ordered := run.CreatedAt
		if contracts.TerminalRun(run.Status) {
			ordered = run.UpdatedAt
		}
		key := contracts.MissionKey{Bucket: missionBucket(run.Status), Created: ordered.UTC(), ID: run.ID}
		if after.ID != "" && !missionBefore(after, key) {
			continue
		}
		n := sort.Search(len(rows), func(i int) bool { return missionBefore(key, rows[i].Key) })
		if n >= contracts.MissionPageSize+1 {
			continue
		}
		x := contracts.MissionRow{Key: key, AgentRef: s.AgentReference(), MissionRun: contracts.MissionRun{ID: run.ID, Session: s.ID, Agent: s.AgentID, Title: s.Title, Topology: s.Topology, Status: run.Status, Step: run.CheckpointStep, Updated: run.UpdatedAt.UTC(), Quota: q.MaxRunTokens, Used: m.missionUsage[run.ID].spent}}
		rows = slices.Insert(rows, n, x)
		if len(rows) > contracts.MissionPageSize+1 {
			rows = rows[:contracts.MissionPageSize+1]
		}
	}
	byRun := map[string]*contracts.MissionRow{}
	for i := range rows {
		byRun[rows[i].ID] = &rows[i]
	}
	latest := map[string]*memorySwarm{}
	for _, g := range m.swarmGroups {
		if byRun[g.parent] == nil {
			continue
		}
		prior := latest[g.parent]
		if prior == nil || g.step > prior.step || g.step == prior.step && g.ToolCallID > prior.ToolCallID {
			latest[g.parent] = g
		}
	}
	for i := range rows {
		x := &rows[i]
		r := m.runs[x.ID]
		x.Interaction = r.InteractionView()
		if q.App == "" {
			session := m.sessions[x.Session].session
			x.Head = session.ActiveHead()
			x.Lineage = session.LineageRevision
		}
		var in struct {
			Edge edge.Target `json:"edge_workspace"`
		}
		_ = json.Unmarshal(r.Input, &in)
		x.Hands.Target = "CLOUD"
		if in.Edge.DeviceID != "" {
			x.Hands = contracts.MissionHands{Target: "EDGE", Device: in.Edge.DeviceID, Mount: in.Edge.MountID}
		}
		if x.Topology == "" {
			x.Topology = "DIRECT"
		}
		var o struct {
			Cap int64 `json:"max_run_tokens"`
		}
		_ = json.Unmarshal(r.Overrides, &o)
		x.Quota = contracts.MissionMin(x.Quota, o.Cap)
		if ceiling := m.sessions[x.Session].session.DelegationCeiling; ceiling != "" {
			o.Cap = 0
			_ = json.Unmarshal([]byte(ceiling), &o)
			x.Quota = contracts.MissionMin(x.Quota, o.Cap)
		}
		if p := m.plans[x.ID]; len(p) > 0 {
			last := p[len(p)-1]
			x.Plan = contracts.MissionProgress{Revision: last.Revision, Total: len(last.Items)}
			for _, it := range last.Items {
				if it.Status == "completed" {
					x.Plan.Completed++
				}
			}
		}
		last := latest[x.ID]
		if last != nil {
			x.Swarm.ID, x.Swarm.Status = last.ID, last.Status
			for _, mem := range last.Members {
				if !visible(mem.SessionID, mem.AgentID) {
					continue
				}
				x.Swarm.Members = append(x.Swarm.Members, contracts.MissionMember{Key: mem.TaskKey, Agent: mem.AgentID, Run: mem.RunID, Status: mem.Status})
			}
			x.Swarm.CountMembers()
		}
	}
	// Aggregate the at-most-one-page set in one pass, ignoring abandoned timeline segments.
	for _, cp := range m.workspaceCheckpoints {
		x := byRun[cp.RunID]
		if x == nil || x.Session != cp.SessionID {
			continue
		}
		h := m.sessions[x.Session]
		if m.checkpointVisible(h, h.session.ActiveHead(), cp) {
			x.Diff.Checkpoints++
			x.Diff.Files += int64(cp.FilesChangedCount)
			x.Diff.Added += int64(cp.LinesAdded)
			x.Diff.Deleted += int64(cp.LinesDeleted)
		}
	}
	m.mu.RUnlock()
	// Registry operations acquire their own lock before the session store when
	// publishing. Resolve the at-most-one-page set after releasing the session lock.
	caps := map[string]int64{}
	catalog := m.AgentRegistry()
	for i := range rows {
		x := &rows[i]
		cap, ok := caps[x.AgentRef]
		if !ok {
			a, e := catalog.Get(ctx, q.Owner, x.AgentRef, 0)
			if e == nil {
				cap = a.Version.HarnessDefaults.MaxRunTokens
			}
			caps[x.AgentRef] = cap
		}
		x.Quota = contracts.MissionMin(x.Quota, cap)
	}
	return contracts.MissionPage(q, rows), nil
}
