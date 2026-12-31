package engine

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// This is a closed owner operation. The originating meeting and the approved
// prompt cannot select tools, override arguments or invoke a model.
func (s *runStep) calendarTurn(ctx context.Context) error {
	item := *s.calendarApproval
	if slices.Contains(s.h.cfg.ApprovalTools, "gcal_create_event") || slices.Contains(s.h.cfg.ApprovalTools, "gcal_list_events") ||
		s.h.cfg.CalendarPrep == nil || s.session.ParentSessionID != "" || s.in.UntrustedInterop || s.in.Delegated ||
		item.AgentVersion != s.profile.AgentVersion || s.c.Version == 0 || !slices.Contains(s.profile.ToolNames, "gcal_create_event") ||
		!slices.Contains(s.profile.ToolNames, "gcal_list_events") || len(s.c.Calls) > 0 || s.c.ToolIntent != nil || s.c.JobID != "" {
		return api.ErrForbidden
	}
	if err := s.h.checkAgentRevision(ctx, s.session, s.profile); err != nil {
		return err
	}
	if err := ifc.Observe(ctx, s.inputSource()); err != nil {
		return err
	}
	if !s.c.started() {
		evidence, err := json.Marshal(checkpoint{UntrustedSource: s.inputSource()})
		if err != nil {
			return err
		}
		s.c.ModelStep, s.c.OriginSeq = 1, s.session.LastSeq+1
		event := harness.SessionEvent{Role: api.User, Modality: api.Text, Text: item.ForegroundPrompt, Tool: evidence}
		return s.commit(ctx, store.RunStep{Status: store.RunRunning, Events: []harness.SessionEvent{event}}, []RuntimeEvent{{Type: "turn.started"}})
	}
	if err := defcon.CheckExternalTool(api.ExternalMutation); err != nil {
		return err
	}
	if err := chargeTool(ctx, api.ToolIdempotencyKey(s.run.ID, 1, "calendar-prep")); err != nil {
		return err
	}
	status, err := s.h.cfg.CalendarPrep(ctx, item)
	if err != nil {
		return err
	}
	var text string
	switch status {
	case api.PrepVerified:
		text = "I verified the private 15-minute preparation block on your calendar."
	case api.PrepConflict:
		text = "Another event occupies the approved preparation time. I did not create a block."
	case api.PrepStale:
		text = "The approved meeting or time slot is no longer available. I did not create a block."
	case api.PrepFailed:
		text = "I could not confirm the calendar details before writing. I did not create a block."
	case api.PrepUncertain:
		text = "I could not verify the preparation block. Check your calendar before creating another one."
	default:
		return api.ErrInvalid
	}
	reply := harness.SessionEvent{Role: api.Assistant, Modality: api.Text, Text: text}
	return s.commit(ctx, store.RunStep{Status: store.RunCompleted, CalendarOutcome: status, Events: []harness.SessionEvent{reply}},
		[]RuntimeEvent{{Type: "turn.completed", Text: text, Step: 1}})
}
