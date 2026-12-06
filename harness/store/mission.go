package store

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
)

const MissionPageSize = 24

type MissionQuery struct {
	Owner                             api.Scope
	App, Actor, ActorType, Room, Page string
	Allowed                           []string
	MaxRunTokens                      int64
}
type MissionReader interface {
	Mission(context.Context, MissionQuery) (MissionSnapshot, error)
}
type MissionSnapshot struct {
	Cursor string         `json:"cursor"`
	Active []MissionRun   `json:"active_fleet"`
	Recent []MissionRun   `json:"recent_runs"`
	Inbox  []MissionInbox `json:"action_inbox"`
	Next   string         `json:"next_page,omitempty"`
}
type MissionProgress struct {
	Revision  int `json:"revision"`
	Completed int `json:"completed"`
	Total     int `json:"total"`
}
type MissionMember struct {
	Key    string    `json:"task_key"`
	Agent  string    `json:"target_agent_id"`
	Run    string    `json:"child_run_id"`
	Status RunStatus `json:"status"`
}

func (s *MissionSwarm) count() {
	s.Total = len(s.Members)
	for _, m := range s.Members {
		if terminalRun(m.Status) {
			s.Completed++
		}
	}
}

type MissionSwarm struct {
	Members   []MissionMember `json:"members,omitempty"`
	ID        string          `json:"group_id,omitempty"`
	Status    string          `json:"status,omitempty"`
	Completed int             `json:"completed"`
	Total     int             `json:"total"`
}
type MissionHands struct {
	Target string `json:"target"`
	Device string `json:"device_id,omitempty"`
	Mount  string `json:"mount_id,omitempty"`
	Name   string `json:"device_name,omitempty"`
	State  string `json:"state,omitempty"`
}
type MissionDiff struct {
	Checkpoints int   `json:"checkpoints"`
	Files       int64 `json:"files_changed_count"`
	Added       int64 `json:"lines_added"`
	Deleted     int64 `json:"lines_deleted"`
}
type MissionRun struct {
	Head     uint64          `json:"active_head_seq_no,omitempty"`
	Lineage  uint64          `json:"lineage_revision,omitempty"`
	ID       string          `json:"run_id"`
	Session  string          `json:"session_id"`
	Agent    string          `json:"agent_id"`
	Title    string          `json:"title"`
	Topology string          `json:"topology"`
	Status   RunStatus       `json:"status"`
	Step     int             `json:"checkpoint_step"`
	Updated  time.Time       `json:"updated_at"`
	Plan     MissionProgress `json:"plan"`
	Swarm    MissionSwarm    `json:"swarm"`
	Hands    MissionHands    `json:"hands"`
	Used     int64           `json:"tokens_used"`
	Quota    int64           `json:"token_quota"`
	Diff     MissionDiff     `json:"workspace_diff"`
}
type MissionInbox struct {
	Run         string       `json:"run_id"`
	Session     string       `json:"session_id"`
	Agent       string       `json:"agent_id"`
	Interaction *Interaction `json:"interaction"`
	Omitted     bool         `json:"args_omitted,omitempty"`
}
type missionKey struct {
	Bucket  int
	Created time.Time
	ID      string
}
type missionRow struct {
	MissionRun
	key         missionKey
	interaction *Interaction
	agentRef    string
}

func missionBucket(s RunStatus) int {
	if s == RunWaitingApproval || s == RunWaitingUserInput {
		return 0
	}
	if terminalRun(s) {
		return 2
	}
	return 1
}
func missionBefore(a, b missionKey) bool {
	if a.Bucket != b.Bucket {
		return a.Bucket < b.Bucket
	}
	if !a.Created.Equal(b.Created) {
		return a.Created.After(b.Created)
	}
	return a.ID > b.ID
}
func (q MissionQuery) key() (missionKey, error) {
	var k missionKey
	if q.Owner.Validate() != nil {
		return k, api.ErrInvalid
	}
	if id, ok := strings.CutPrefix(q.Owner.TenantID, "app."); ok {
		if q.App != id || q.App == "" || !api.ValidExternalID(q.Actor) || q.ActorType != "" && q.ActorType != "AGENT" && q.ActorType != "HUMAN" && q.ActorType != "SYSTEM" || q.Room != "" && !api.ValidExternalID(q.Room) {
			return k, api.ErrForbidden
		}
	} else if q.Actor != "" || q.App != "" || q.Room != "" {
		return k, api.ErrForbidden
	}
	if len(q.Page) > 280 {
		return k, api.ErrInvalid
	}
	if q.Page != "" {
		b, err := base64.RawURLEncoding.DecodeString(q.Page)
		if err != nil || len(b) > 200 || json.Unmarshal(b, &k) != nil || k.Bucket < 0 || k.Bucket > 2 || !validID(k.ID) || k.Created.IsZero() {
			return k, api.ErrInvalid
		}
	}
	return k, nil
}
func missionPage(q MissionQuery, rows []missionRow) MissionSnapshot {
	out := MissionSnapshot{Active: []MissionRun{}, Recent: []MissionRun{}, Inbox: []MissionInbox{}}
	if len(rows) > MissionPageSize {
		rows = rows[:MissionPageSize]
		b, _ := json.Marshal(rows[len(rows)-1].key)
		out.Next = base64.RawURLEncoding.EncodeToString(b)
	}
	for _, r := range rows {
		if r.key.Bucket == 2 {
			out.Recent = append(out.Recent, r.MissionRun)
		} else {
			out.Active = append(out.Active, r.MissionRun)
		}
		if r.interaction != nil && r.key.Bucket == 0 {
			i := *r.interaction
			trimmed := len(i.ProposedArgs) > 16<<10
			if trimmed {
				i.ProposedArgs = nil
			}
			out.Inbox = append(out.Inbox, MissionInbox{r.ID, r.Session, r.Agent, &i, trimmed})
		}
	}
	out.SetCursor(q.Owner, q.Actor, q.Room, q.Page)
	return out
}
func (o *MissionSnapshot) SetCursor(scope api.Scope, actor, room, page string) {
	o.Cursor = ""
	b, _ := json.Marshal([]any{scope, actor, room, page, *o})
	sum := sha256.Sum256(b)
	o.Cursor = hex.EncodeToString(sum[:])
}
func missionMin(a, b int64) int64 {
	if a == 0 {
		return b
	}
	if b == 0 {
		return a
	}
	return min(a, b)
}

type missionUsage struct{ spent, last int64 }

func (m *Memory) missionMeter(r Run, e RunEvent) {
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
func (m *Memory) Mission(ctx context.Context, q MissionQuery) (MissionSnapshot, error) {
	after, err := q.key()
	if err != nil {
		return MissionSnapshot{}, err
	}
	if err = ctx.Err(); err != nil {
		return MissionSnapshot{}, err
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
		source, e := AuthorizeSystemDelegation(ctx, m, m.AgentRegistry(), child)
		if e == nil && (q.App == "" || slices.Contains(q.Allowed, source.AgentID)) {
			authorized[child.ID] = source.ID
		}
	}
	if err = ctx.Err(); err != nil {
		return MissionSnapshot{}, err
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
	var rows []missionRow
	for _, run := range m.runs {
		if run.Owner != q.Owner || run.Origin != OriginUserTurn {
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
			p := contentOf(run).Participant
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
		if terminalRun(run.Status) {
			ordered = run.UpdatedAt
		}
		key := missionKey{missionBucket(run.Status), ordered.UTC(), run.ID}
		if after.ID != "" && !missionBefore(after, key) {
			continue
		}
		n := sort.Search(len(rows), func(i int) bool { return missionBefore(key, rows[i].key) })
		if n >= MissionPageSize+1 {
			continue
		}
		x := missionRow{key: key, agentRef: s.AgentReference(), MissionRun: MissionRun{ID: run.ID, Session: s.ID, Agent: s.AgentID, Title: s.Title, Topology: s.Topology, Status: run.Status, Step: run.CheckpointStep, Updated: run.UpdatedAt.UTC(), Quota: q.MaxRunTokens, Used: m.missionUsage[run.ID].spent}}
		rows = slices.Insert(rows, n, x)
		if len(rows) > MissionPageSize+1 {
			rows = rows[:MissionPageSize+1]
		}
	}
	byRun := map[string]*missionRow{}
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
		x.interaction = r.interactionView()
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
			x.Hands = MissionHands{Target: "EDGE", Device: in.Edge.DeviceID, Mount: in.Edge.MountID}
		}
		if x.Topology == "" {
			x.Topology = "DIRECT"
		}
		var o struct {
			Cap int64 `json:"max_run_tokens"`
		}
		_ = json.Unmarshal(r.Overrides, &o)
		x.Quota = missionMin(x.Quota, o.Cap)
		if ceiling := m.sessions[x.Session].session.DelegationCeiling; ceiling != "" {
			o.Cap = 0
			_ = json.Unmarshal([]byte(ceiling), &o)
			x.Quota = missionMin(x.Quota, o.Cap)
		}
		if p := m.plans[x.ID]; len(p) > 0 {
			last := p[len(p)-1]
			x.Plan = MissionProgress{Revision: last.Revision, Total: len(last.Items)}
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
				x.Swarm.Members = append(x.Swarm.Members, MissionMember{mem.TaskKey, mem.AgentID, mem.RunID, mem.Status})
			}
			x.Swarm.count()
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
		cap, ok := caps[x.agentRef]
		if !ok {
			a, e := catalog.Get(ctx, q.Owner, x.agentRef, 0)
			if e == nil {
				cap = a.Version.HarnessDefaults.MaxRunTokens
			}
			caps[x.agentRef] = cap
		}
		x.Quota = missionMin(x.Quota, cap)
	}
	return missionPage(q, rows), nil
}
