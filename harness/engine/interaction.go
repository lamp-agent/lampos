package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type interactiveRunKey struct{}
type approvedDispatchKey struct{}
type dispatchAuthorization struct {
	call  providers.ToolCall
	class api.SideEffectClass
	run   store.Run
}

const reconciliationRequired = "uncertain_effect_requires_reconciliation"

var errToolClassChanged = errors.New("tool effect classification changed")
var errInteractionWaiting = errors.New("waiting for user interaction")

var askUserTool = providers.ToolDefinition{
	Name:        "ask_user",
	Description: "Pause this run to ask the user a question with labeled options or a freeform answer. Use stable option IDs.",
	Parameters:  json.RawMessage(`{"type":"object","additionalProperties":false,"required":["question","options","allow_multiple","allow_freeform"],"properties":{"question":{"type":"string","minLength":1,"maxLength":4096},"options":{"type":"array","maxItems":32,"items":{"type":"object","required":["id","label"],"additionalProperties":false,"properties":{"id":{"type":"string","minLength":1,"maxLength":128},"label":{"type":"string","minLength":1,"maxLength":512},"description":{"type":"string","maxLength":2048}}}},"allow_multiple":{"type":"boolean"},"allow_freeform":{"type":"boolean"}}}`),
}

func (h *DynamicHarness) approvalReason(name string, class api.SideEffectClass) string {
	if name == "edge_exec_command" || slices.Contains(h.cfg.ApprovalTools, name) {
		return "tool_policy"
	}
	if class == api.ExternalMutation && name != "generate_media" && toolRoute(name) != codeRoute {
		return "external_mutation"
	}
	return ""
}
func (s *runStep) started(c providers.ToolCall) RuntimeEvent {
	return RuntimeEvent{Type: "agent.tool.started", CallID: c.ID, ToolName: c.Name, Step: s.c.ModelStep}
}
func (s *runStep) effectiveCall(c providers.ToolCall) providers.ToolCall {
	if s.c.EffectiveArgs != "" {
		c.Arguments = s.c.EffectiveArgs
	}
	return c
}
func (s *runStep) matchesDecision(c providers.ToolCall) bool {
	i, d := s.c.Interaction, s.c.Decision
	return i != nil && d != nil && i.InteractionID == d.InteractionID && i.CallID == d.CallID && i.CallID == c.ID && i.ToolName == c.Name
}

// An ordinary approval or approval of a different risk cannot authorize a
// newly flagged action. Edits must pass the guard with their actual values.
func (s *runStep) approvedIFC(c providers.ToolCall, reason string) bool {
	return api.IsIFCReason(reason) && s.matchesDecision(c) &&
		s.c.Decision.Decision == store.Approve && s.c.Interaction.RiskReason == reason &&
		store.SameToolArguments(s.c.Interaction.ProposedArgs, json.RawMessage(c.Arguments))
}
func (s *runStep) consumeToolDecision(ctx context.Context) {
	if s.c.Decision != nil && s.c.Decision.Decision == store.ModifyAndApprove {
		s.rememberArgumentEdit(ctx)
		s.c.EffectiveArgs = string(s.c.Decision.ModifiedArgs)
	}
	s.clearInteraction()
}
func (s *runStep) clearInteraction() {
	s.c.UntrustedReply = false
	s.c.Interaction = nil
	s.c.Decision = nil
	s.c.DecisionClass = ""
	s.c.InteractionSchema = nil
	s.c.UncertainInnerIndex = nil
	s.c.UncertainInnerHash = ""
	s.c.UncertainInnerArgsHash = ""
	s.c.InnerEffectClass = ""
}
func (s *runStep) waitInteraction(c providers.ToolCall, reason string) error {
	s.c.UntrustedReply = false
	s.c.Decision = nil
	p := &store.Interaction{AllowedDecisions: []string{store.Approve, store.ModifyAndApprove, store.Reject}, InteractionID: dispatchID("interaction", s.run.ID, fmt.Sprint(s.run.CheckpointStep+1), c.ID), Kind: store.InteractionHITL, CallID: c.ID, ToolName: c.Name, ProposedArgs: json.RawMessage(c.Arguments), RiskReason: reason}
	if c.Name == "edge_exec_command" {
		// The signed passport is for the exact command shown to the owner.
		p.AllowedDecisions = []string{store.Approve, store.Reject}
	}
	if reason == reconciliationRequired {
		p.AllowedDecisions = []string{store.Reject}
	}
	for _, d := range s.definitions {
		if d.Name == c.Name {
			s.c.InteractionSchema = d.Parameters
			break
		}
	}
	s.c.Interaction = p
	return errInteractionWaiting
}
func (s *runStep) ask(ctx context.Context, c providers.ToolCall) error {
	var q store.Question
	if err := json.Unmarshal([]byte(c.Arguments), &q); err != nil {
		return s.toolError(ctx, c, api.ErrInvalid)
	}
	if err := q.Validate(); err != nil {
		return s.toolError(ctx, c, err)
	}
	err := s.waitInteraction(c, "")
	s.c.Interaction.AllowedDecisions = nil
	s.c.Interaction.Kind = store.InteractionAsk
	s.c.Interaction.Question = q
	s.c.Interaction.ProposedArgs = nil
	return err
}
func (s *runStep) commitInteraction(ctx context.Context) error {
	p := s.c.Interaction
	if p == nil {
		return errInvalidCheckpoint
	}
	if api.IsIFCReason(p.RiskReason) {
		telemetry.AuditPolicyBlock(ctx)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	status := store.RunWaitingApproval
	if p.Kind == store.InteractionAsk {
		status = store.RunWaitingUserInput
	}
	return s.commit(ctx, store.RunStep{Status: status, LastError: p.RiskReason, Stream: []store.RunEvent{{Type: "agent.interaction." + p.Kind, Data: raw}}}, nil)
}
