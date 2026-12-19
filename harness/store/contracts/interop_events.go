package contracts

import (
	"context"
	"math"

	"github.com/lamp-agent/lampos/api"
)

// TaskJournalQuery retains session sequence numbers so a subscriber can
// reconnect on another replica. Other turns and private journal records are
// excluded before applying the page limit. History reads the latest messages.
type TaskJournalQuery struct {
	SessionID, RunID string
	After            uint64
	Limit            int
	History          bool
	Latest           bool
	Resources        bool
}

type TaskJournal interface {
	ListTaskJournal(context.Context, api.Scope, TaskJournalQuery) ([]RunEvent, error)
}

// EventTypes returns an independent copy of the public journal allowlist.
func (q TaskJournalQuery) EventTypes() []string {
	if q.Resources {
		return []string{"agent.canvas.created", "agent.canvas.patched", "tool.result"}
	}
	if q.History {
		return []string{
			"agent.interaction.ask_user", "agent.interaction.hitl_required", "agent.interaction.resolved", "agent.steer.applied", "turn.completed",
		}
	}
	return []string{
		"run.status", "run.resuming", "run.quarantined", "turn.started", "model.started",
		"tool.call", "agent.tool.started", "tool.result", "agent.plan.updated", "swarm.updated",
		"agent.interaction.ask_user", "agent.interaction.hitl_required", "agent.interaction.resolved",
		"agent.steer.applied", "turn.completed", "turn.failed",
	}
}

func (q TaskJournalQuery) Valid(o api.Scope) error {
	if o.Validate() != nil || !ValidID(q.SessionID) || (!ValidID(q.RunID) && !(q.Resources && q.RunID == "")) || q.After > math.MaxInt64 || ValidPage(q.Limit) != nil || (q.Resources && q.History) {
		return api.ErrInvalid
	}
	return nil
}
