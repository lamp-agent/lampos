package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/lamp-agent/lampos/api/evaltrace"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

func (p HarnessProfile) evalConfig(s harness.Session) evaltrace.AgentConfig {
	prompt := p.SystemPrompt
	if prompt == "" {
		prompt = systemInstructions
	}
	hash := sha256.Sum256([]byte(prompt))
	id, rev := p.AgentID, p.AgentVersion
	if id == "" {
		id, rev = s.AgentID, s.AgentVersion
	}
	return evaltrace.AgentConfig{DisabledMiddleware: slices.Clone(p.disabledMiddleware), AgentID: id, AgentVersion: rev, ModelRole: string(p.ModelRole), MaxRecentTurns: p.MaxRecentTurns, MaxContextTokens: p.MaxContextTokens, MaxSteps: p.MaxSteps, MaxToolConcurrency: p.MaxToolConcurrency, CodeModeEnabled: p.CodeModeEnabled, ComputerAccess: p.ComputerAccess, ToolNames: slices.Clone(p.ToolNames), SkillNames: slices.Clone(p.SkillNames), SandboxPolicy: p.SandboxPolicy, MemoryPolicy: p.MemoryPolicy, SystemPromptDigest: hex.EncodeToString(hash[:]), SystemPrompt: prompt, Persona: p.Persona, PromptStatus: "recorded"}
}

// The event records the settings actually used for this turn, even after the
// Agent publishes a replacement blueprint. Public history contains no instructions.
func evalReceipt(ctx context.Context, config evaltrace.AgentConfig, origin uint64, proactive bool, correction string) json.RawMessage {
	return answerReceipt(ctx, config, origin, proactive, false, correction, "", nil)
}

func answerReceipt(ctx context.Context, config evaltrace.AgentConfig, origin uint64, proactive, personalPulse bool, correction, feedbackRunID string, planReport *plan.VerificationReport, refs ...memory.AnswerReference) json.RawMessage {
	// A private trigger or a live voice tool may never appear in the public
	// timeline. Its answer still carries provenance when re-read later.
	source := ""
	// Ordinary turns already include the original data in their canonical
	// window. Do not propagate a flag from one response to the next after
	// that evidence has left the selected context.
	if (proactive || origin == 0) && ifc.Snapshot(ctx).IsTainted {
		source = "derived_answer"
	}
	b, _ := json.Marshal(struct {
		Config           evaltrace.AgentConfig    `json:"lamp_eval_agent"`
		Origin           uint64                   `json:"lamp_eval_origin_seq,omitempty"`
		Proactive        bool                     `json:"lamp_eval_proactive,omitempty"`
		PersonalPulse    bool                     `json:"lamp_personal_pulse,omitempty"`
		UntrustedSource  string                   `json:"lamp_untrusted_source,omitempty"`
		Correction       string                   `json:"lamp_procedural_correction,omitempty"`
		FeedbackRunID    string                   `json:"lamp_feedback_run_id,omitempty"`
		PlanVerification *plan.VerificationReport `json:"lamp_plan_verification,omitempty"`
		MemoryUses       []memory.AnswerReference `json:"lamp_memory_uses,omitempty"`
	}{config, origin, proactive, personalPulse, source, correction, feedbackRunID, planReport, refs})
	return b
}

type evaluationSearchKey struct{}

// WithEvaluationSearchCounts observes only the row count of each committed
// direct search_memory result during an isolated evaluation turn. Automatic
// recall, rejected calls and nested scripts do not produce observations.
func WithEvaluationSearchCounts(ctx context.Context, observe func(int)) context.Context {
	return context.WithValue(ctx, evaluationSearchKey{}, observe)
}

func countEvaluationSearch(ctx context.Context, receipt activity, result json.RawMessage) {
	observe, _ := ctx.Value(evaluationSearchKey{}).(func(int))
	if observe == nil || receipt.VerifiedTool != "search_memory" {
		return
	}
	var rows []struct{}
	if json.Unmarshal(result, &rows) == nil && rows != nil {
		observe(len(rows))
	}
}

// WithEvaluationDocuments projects an isolated trial's captured documents
// through the same bounded, user-authority tail as current conversation state.
func WithEvaluationDocuments(ctx context.Context, ledger *plan.Ledger, canvases string) context.Context {
	if ledger != nil {
		ctx = context.WithValue(ctx, activePlanKey{}, planProjection{ledger: ledger})
	}
	if canvases != "" {
		ctx = context.WithValue(ctx, canvasTailKey{}, canvases)
	}
	return ctx
}
