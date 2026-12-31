package engine

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
)

// This notification is fixed by the binding. Neither the trigger instruction
// nor the webhook may select a tool, invoke a model or request an approval.
func (s *runStep) publishGitHubFailure(ctx context.Context) error {
	var events []struct {
		ID      string              `json:"external_event_id"`
		Payload pulse.GitHubFailure `json:"payload"`
	}
	if s.c.ModelStep != 1 || len(s.c.Calls) != 0 || s.in.Participant == nil ||
		s.in.Participant.ActorType != "HUMAN" || s.in.Participant.ActorID != s.run.Owner.UserID ||
		json.Unmarshal(s.in.Events, &events) != nil || len(events) != 1 || !pulse.IsGitHubFailureID(events[0].ID) || !events[0].Payload.Valid() {
		return api.ErrForbidden
	}
	if err := s.h.checkAgentRevision(ctx, s.session, s.profile); err != nil {
		return err
	}
	if err := ifc.Observe(ctx, "external_events"); err != nil {
		return err
	}
	f := events[0].Payload
	text := fmt.Sprintf("GitHub Actions workflow %d failed on run #%d, attempt %d. Check the failed jobs in Actions before retrying.", f.Workflow, f.Number, f.Attempt)
	item := s.reportItem(text)
	item.Title = "GitHub Actions failed"
	// There was no inference. Store only the source and visibility flags,
	// without associating an unused model configuration or system prompt.
	event := harness.SessionEvent{Role: api.Assistant, Modality: api.Text, Text: text,
		Tool: json.RawMessage(`{"lamp_eval_proactive":true,"lamp_personal_pulse":true,"lamp_untrusted_source":"derived_answer"}`)}
	return s.commit(ctx, store.RunStep{Status: store.RunCompleted, InboxItem: item, Events: []harness.SessionEvent{event}},
		[]RuntimeEvent{{Type: "turn.completed", Step: s.c.ModelStep, Text: text, PersonalPulse: true}})
}
