package contracts

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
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

// ShouldRecordTerminal applies only to committed transitions. Replayed reads
// and stale workers must not count a terminal transition again.
func (r Run) ShouldRecordTerminal() bool {
	return TerminalRun(r.Status) && LiveAccounting(r.Owner)
}

const MaxTraceNodes = 1024

func (r *Run) TraceNode() api.TraceNode {
	return api.TraceNode{RunID: r.ID, ParentRunID: r.ParentRunID, SessionID: r.SessionID, AgentID: r.BoundAgentID,
		AgentVersion: r.AgentVersion, Status: string(r.Status), DelegationKind: r.DelegationKind,
		AllocatedTokenBudget: r.AllocatedTokenBudget, OffloadedArtifactBytes: r.OffloadedArtifactBytes,
		ReturnedSummaryChars: r.ReturnedSummaryChars, BotHopCount: r.BotHopCount, CreatedAt: r.CreatedAt.UTC(), UpdatedAt: r.UpdatedAt.UTC(),
		SelfUsage: r.SelfUsage, SubtreeUsage: r.SubtreeUsage}
}

// Track the latest completed barrier per coordinator. Completion order is
// recorded under the barrier lock independently of row or admission order.
type traceBarrier struct {
	step            int
	created, joined time.Time
	members         []SwarmMemberTiming
}

type TraceBarriers map[string]*traceBarrier

func (groups TraceBarriers) Observe(r Run, step int, created, joined time.Time, finish SwarmMemberTiming) {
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

func (groups TraceBarriers) Apply(tree api.TraceTree) api.TraceTree {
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
func TraceActor(ctx context.Context, o api.Scope) (api.Participant, error) {
	if !strings.HasPrefix(o.TenantID, "app.") {
		return api.Participant{}, nil
	}
	a, ok := api.InitiatingParticipant(ctx)
	if !ok || !api.ValidExternalID(a.ActorID) || (a.ActorType != "HUMAN" && a.ActorType != "AGENT" && a.ActorType != "SYSTEM") {
		return api.Participant{}, api.ErrForbidden
	}
	return a, nil
}

func (r *Run) TraceActorMatches(actor api.Participant) bool {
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

func LiveAccounting(owner api.Scope) bool {
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	return err == nil && c.Class == traffic.Live
}
