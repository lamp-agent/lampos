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
func (s *runStep) publishGitHubNotification(ctx context.Context) error {
	var events []struct {
		ID      string          `json:"external_event_id"`
		Payload json.RawMessage `json:"payload"`
	}
	if s.c.ModelStep != 1 || len(s.c.Calls) != 0 || s.in.Participant == nil ||
		s.in.Participant.ActorType != "HUMAN" || s.in.Participant.ActorID != s.run.Owner.UserID ||
		json.Unmarshal(s.in.Events, &events) != nil || len(events) != 1 || !pulse.IsGitHubNotificationID(events[0].ID) {
		return api.ErrForbidden
	}
	title, text, err := githubNotificationText(events[0].Payload)
	if err != nil {
		return err
	}
	if err := s.h.checkAgentRevision(ctx, s.session, s.profile); err != nil {
		return err
	}
	if err := ifc.Observe(ctx, "external_events"); err != nil {
		return err
	}
	item := s.reportItem(text)
	item.Title = title
	// There was no inference. Store only the source and visibility flags,
	// without associating an unused model configuration or system prompt.
	event := harness.SessionEvent{Role: api.Assistant, Modality: api.Text, Text: text,
		Tool: json.RawMessage(`{"lamp_eval_proactive":true,"lamp_personal_pulse":true,"lamp_untrusted_source":"derived_answer"}`)}
	return s.commit(ctx, store.RunStep{Status: store.RunCompleted, InboxItem: item, Events: []harness.SessionEvent{event}},
		[]RuntimeEvent{{Type: "turn.completed", Step: s.c.ModelStep, Text: text, PersonalPulse: true}})
}

func githubNotificationText(payload json.RawMessage) (title, text string, err error) {
	var f pulse.GitHubFailure
	if json.Unmarshal(payload, &f) == nil && f.Valid() {
		return "GitHub Actions failed", fmt.Sprintf("GitHub Actions workflow %d failed on run #%d, attempt %d. Check the failed jobs in Actions before retrying.", f.Workflow, f.Number, f.Attempt), nil
	}
	var pr pulse.GitHubPullRequest
	if json.Unmarshal(payload, &pr) != nil || !pr.Valid() {
		return "", "", api.ErrForbidden
	}
	ref := fmt.Sprintf("GitHub pull request #%d", pr.Number)
	switch pr.Action {
	case "opened":
		return "New pull request", ref + " was opened. Check the proposed changes.", nil
	case "reopened":
		return "Pull request reopened", ref + " was reopened. Check what changed since it closed.", nil
	case "ready_for_review":
		return "Pull request ready for review", ref + " is ready for review. Check the latest changes.", nil
	case "review_requested":
		return "Review requested", "A review was requested on " + ref + ". Check who was asked to review.", nil
	case "changes_requested":
		return "Changes requested", "A reviewer requested changes on " + ref + ". Check the review for details.", nil
	}
	return "", "", api.ErrForbidden
}
