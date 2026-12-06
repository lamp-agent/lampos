package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type wakeupRunKey struct{}

var wakeupTools = []providers.ToolDefinition{
	{Name: "schedule_wakeup", Description: "Schedule an independent future reminder with an instruction, or use sleep mode to suspend this run until wake_at.", Parameters: json.RawMessage(`{"type":"object","required":["wake_at"],"properties":{"wake_at":{"type":"string","format":"date-time"},"mode":{"type":"string","enum":["reminder","sleep"]},"instruction":{"type":"string","maxLength":8192}},"additionalProperties":false}`)},
	{Name: "list_wakeups", Description: "List reminder timers owned by this participant in this session. Pass the last trigger ID as after to continue.", Parameters: json.RawMessage(`{"type":"object","properties":{"after":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50}},"additionalProperties":false}`)},
	{Name: "cancel_wakeup", Description: "Cancel a future reminder by its trigger ID and observed revision.", Parameters: json.RawMessage(`{"type":"object","required":["trigger_id","revision"],"properties":{"trigger_id":{"type":"string"},"revision":{"type":"integer","minimum":1}},"additionalProperties":false}`)},
}

func wakeupTool(name string) bool {
	return name == "schedule_wakeup" || name == "list_wakeups" || name == "cancel_wakeup"
}

func (s *runStep) handleWakeup(ctx context.Context, c providers.ToolCall) error {
	control := s.h.cfg.Wakeups
	if control == nil || ctx.Value(wakeupRunKey{}) != true {
		return s.toolError(ctx, c, api.ErrForbidden)
	}
	caller := pulse.Caller{Owner: s.run.Owner, ActorID: s.run.Owner.UserID, ActorType: "HUMAN", Fence: &pulse.LeaseFence{RunID: s.run.ID, SessionID: s.session.ID, AgentID: s.session.AgentID, AgentVersion: s.profile.AgentVersion, Epoch: s.run.LeaseEpoch}}
	if p := s.in.Participant; p != nil {
		caller.ActorID, caller.ActorType = p.ActorID, p.ActorType
	}
	var result any
	var err error
	switch c.Name {
	case "schedule_wakeup":
		var q struct {
			WakeAt      time.Time `json:"wake_at"`
			Mode        string    `json:"mode"`
			Instruction string    `json:"instruction"`
		}
		if err = parseArgs(c.Arguments, &q); err != nil || q.WakeAt.IsZero() {
			return s.toolError(ctx, c, api.ErrInvalid)
		}
		switch q.Mode {
		case "sleep":
			if q.Instruction != "" || !q.WakeAt.After(s.run.CreatedAt) {
				return s.toolError(ctx, c, api.ErrInvalid)
			}
			raw, _ := json.Marshal(map[string]any{"mode": "sleep", "wake_at": q.WakeAt.UTC()})
			return s.finishToolStep(ctx, c, raw, activity{}, store.RunStep{Status: store.RunWaitingTimer, WakeAt: q.WakeAt.UTC()})
		case "", "reminder":
			if strings.TrimSpace(q.Instruction) == "" || len(q.Instruction) > 8192 {
				return s.toolError(ctx, c, api.ErrInvalid)
			}
			spec := pulse.Spec{Kind: pulse.OneShot, SessionID: s.session.ID, AgentID: s.session.AgentID, Instruction: q.Instruction, FireAt: &q.WakeAt, OperationID: s.c.ToolIntent.Key}
			result, err = control.Create(ctx, caller, spec)
		default:
			return s.toolError(ctx, c, api.ErrInvalid)
		}
	case "list_wakeups":
		var q struct {
			After string `json:"after"`
			Limit int    `json:"limit"`
		}
		if parseArgs(c.Arguments, &q) != nil || q.Limit < 0 || q.Limit > 50 {
			return s.toolError(ctx, c, api.ErrInvalid)
		}
		result, err = control.List(ctx, caller, pulse.Filter{SessionID: s.session.ID, AgentID: s.session.AgentID, Kind: pulse.OneShot, After: q.After, Limit: q.Limit})
	case "cancel_wakeup":
		var q struct {
			ID       string `json:"trigger_id"`
			Revision int64  `json:"revision"`
		}
		if parseArgs(c.Arguments, &q) != nil || q.Revision < 1 {
			return s.toolError(ctx, c, api.ErrInvalid)
		}
		err = control.Cancel(ctx, caller, q.ID, q.Revision)
		result = map[string]string{"trigger_id": q.ID, "status": "CANCELED"}
	default:
		return s.toolError(ctx, c, api.ErrInvalid)
	}
	if err != nil {
		for _, cause := range []error{api.ErrInvalid, api.ErrForbidden, api.ErrConflict, pulse.ErrRevisionConflict, pulse.ErrNotFound} {
			if errors.Is(err, cause) {
				return s.toolError(ctx, c, cause)
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// An RPC response may have been lost after commit. Retain the intent
		// so the same receipt key/revision is used on the next worker.
		return s.waitRemoteRetry(ctx, "")
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	out, err := s.inlineResult(ctx, c.Name, raw)
	if err != nil {
		return err
	}
	return s.finishTool(ctx, c, out, activity{})
}
