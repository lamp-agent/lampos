package memstore

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (m *Memory) RecordNegativeFeedback(ctx context.Context, owner api.Scope, id string) error {
	return m.RecordNegativeFeedbackWithReason(ctx, owner, id, "")
}

func (m *Memory) RecordNegativeFeedbackWithReason(ctx context.Context, owner api.Scope, id string, reason api.FeedbackReason) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	data, err := contracts.FeedbackData(reason)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	run, ok := m.runs[id]
	if !ok || run.Owner != owner {
		return contracts.ErrNotFound
	}
	actor, err := contracts.FeedbackActor(ctx, owner)
	if err != nil || !run.TraceActorMatches(actor) {
		return api.ErrForbidden
	}
	for _, event := range m.sessions[run.SessionID].stream {
		if event.RunID == run.ID && event.Type == contracts.NegativeFeedbackEvent {
			return contracts.CheckFeedbackRetry(event.Data, reason)
		}
	}
	if !run.AcceptsNewFeedback(owner) {
		return api.ErrForbidden
	}
	m.streamLocked(run, contracts.RunEvent{Type: contracts.NegativeFeedbackEvent, Data: data})
	return nil
}

func (m *Memory) DecideInteraction(ctx context.Context, o api.Scope, id string, d contracts.InteractionDecision) (contracts.Run, error) {
	d = contracts.BindDecisionSource(ctx, d)
	if o.Validate() != nil || !d.ValidIdentity() {
		return contracts.Run{}, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.Run{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return contracts.Run{}, contracts.ErrNotFound
	}
	raw, c, err := contracts.DecisionCheckpoint(r, d)
	if err != nil {
		if !errors.Is(err, api.ErrConflict) {
			return contracts.Run{}, err
		}
		for _, e := range m.sessions[r.SessionID].stream {
			if e.RunID != id || e.Type != contracts.DecisionEvent {
				continue
			}
			var a contracts.DecisionReceipt
			if json.Unmarshal(e.Data, &a) == nil && a.InteractionID == d.InteractionID {
				return copyRun(r), contracts.CompareDecision(e.Data, d)
			}
		}
		return contracts.Run{}, err
	}
	if c.InnerIndex != nil && c.InnerEffectClass == api.ExternalMutation && d.Decision != contracts.Reject {
		if c.NextCall < 0 || c.NextCall >= len(c.Calls) {
			return contracts.Run{}, api.ErrConflict
		}
		if err = m.rearmInnerCallLocked(r.ID, c.ModelStep, c.Calls[c.NextCall].ID, *c.InnerIndex, c.InnerHash); err != nil {
			return contracts.Run{}, err
		}
	}
	r.Checkpoint, r.Status, r.LastError = raw, contracts.RunQueued, ""
	r.CheckpointStep++
	m.streamLocked(r, contracts.ReceiptFor(r, c, d))
	return m.storeStatusLocked(r), nil
}
