package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type workflowBinding struct {
	manifest         browserflow.Manifest
	digest           string
	requiresApproval bool
}

func browserTool(action string) string {
	switch action {
	case "fill":
		return "computer_browser_type"
	case "navigate", "click", "select", "press", "download", "extract":
		return "computer_browser_" + action
	default:
		return ""
	}
}

// Resolve against the immutable mount before considering any model-proposed
// arguments or approval. A replay never acquires additional browser grants.
func (h *DynamicHarness) workflow(ctx context.Context, p HarnessProfile, c providers.ToolCall) (*workflowBinding, error) {
	if c.Name != "run_skill_script" {
		return nil, nil
	}
	reg, ok := h.skillRegistry(p).(*skills.Registry)
	if !ok {
		return nil, nil
	}
	m, digest, err := reg.BrowserWorkflow(ctx, p.SkillNames, c)
	if err != nil || digest == "" {
		return nil, err
	}
	lane, pin := p.SkillBundle(m.Name)
	if !p.ComputerAccess || p.SandboxPolicy != api.AgentSandboxPersonal || lane != hands.PersonalLane || pin != digest {
		return nil, api.ErrUnauthorizedForAgent
	}
	w := &workflowBinding{manifest: m, digest: digest}
	for _, step := range m.Steps {
		name := browserTool(step.Action)
		if name == "" || !p.grants(name) {
			return nil, api.ErrUnauthorizedForAgent
		}
		w.requiresApproval = w.requiresApproval || slices.Contains(h.cfg.ApprovalTools, name)
	}
	return w, nil
}

func (h *DynamicHarness) approvalForCall(ctx context.Context, p HarnessProfile, c providers.ToolCall, class api.SideEffectClass) string {
	if reason := h.approvalReason(c.Name, class); reason != "" {
		return reason
	}
	if w, err := h.workflow(ctx, p, c); err == nil && w != nil && w.requiresApproval {
		return "tool_policy"
	}
	return ""
}

func markWorkflowOutput(ctx context.Context) {
	registerIFCSources(ctx, []providers.ToolDefinition{{Name: "run_skill_script", UntrustedOutput: true}})
}

func (w *workflowBinding) metric(ctx context.Context, r browserflow.Receipt) {
	telemetry.RecordCrystallizedWorkflow(ctx, r.Outcome, telemetry.WorkflowMeasurement{
		SourceTokens: w.manifest.SourceTokens, SourceDuration: time.Duration(w.manifest.SourceDurationMS) * time.Millisecond,
		ReplayDuration: time.Duration(r.DurationMS) * time.Millisecond,
	})
}

func (h *DynamicHarness) invokeScript(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall) (json.RawMessage, error) {
	w, err := h.workflow(ctx, p, c)
	if err != nil {
		return nil, err
	}
	if w == nil {
		return h.skillRegistry(p).Invoke(ctx, s.Owner, p.SkillNames, c)
	}
	if api.ToolIdempotencyKeyFromContext(ctx) == "" {
		ctx = api.WithToolIdempotencyKey(ctx, api.ToolIdempotencyKey(harness.ToolRunID(ctx), 1, c.ID))
	}
	ctx = skills.WithWorkflowGrant(ctx, w.digest, h.cfg.MaxInlineToolBytes, func(r browserflow.Receipt) error {
		if !validWorkflowScope(r, harness.ToolRunID(ctx), s.ID, p) {
			return api.ErrConflict
		}
		markWorkflowOutput(ctx)
		w.metric(ctx, r)
		return nil
	})
	return h.skillRegistry(p).Invoke(ctx, s.Owner, p.SkillNames, c)
}

type browserEvidence struct {
	actions    []browserflow.BrowserActionTrace
	incomplete bool
	workflow   *workflowBinding
	receipt    *browserflow.Receipt
}

func validActionScope(a browserflow.BrowserActionTrace, runID, sessionID string, p HarnessProfile) bool {
	return a.RunID == runID && a.SessionID == sessionID && a.TraceID == browserflow.TraceID(runID, sessionID, p.AgentID, p.AgentVersion, a.OperationID)
}

func validWorkflowScope(r browserflow.Receipt, runID, sessionID string, p HarnessProfile) bool {
	for _, action := range r.Trace {
		if !validActionScope(action, runID, sessionID, p) {
			return false
		}
	}
	return true
}

func (s *runStep) collectAction(c providers.ToolCall, key string, a *browserflow.BrowserActionTrace) error {
	if a == nil {
		// The tool succeeded without a recording. Keep the result, but never
		// turn the surrounding partial sequence into an executable skill.
		s.browser.incomplete = true
		return nil
	}
	if !a.Success || a.Validate() != nil || !validActionScope(*a, s.run.ID, s.session.ID, s.profile) || a.OperationID != key || browserTool(a.Action) != c.Name {
		return api.ErrConflict
	}
	s.browser.actions = append(s.browser.actions, *a)
	return nil
}

func (s *runStep) acceptWorkflow(ctx context.Context, c providers.ToolCall, job hands.JobReceipt) error {
	w, err := s.h.workflow(ctx, s.profile, c)
	if err != nil {
		return err
	}
	if w == nil || !job.BrowserWorkflow || job.Result == nil || job.Result.Workflow == nil || job.BundleDigest != w.digest || w.digest != s.c.ToolIntent.BundleDigest {
		return api.ErrConflict
	}
	r := *job.Result.Workflow
	if r.OperationID != s.c.ToolIntent.Key || r.Validate() != nil || !validWorkflowScope(r, s.run.ID, s.session.ID, s.profile) {
		return api.ErrConflict
	}
	markWorkflowOutput(ctx)
	s.browser.workflow, s.browser.receipt = w, &r
	return nil
}

func (b *browserEvidence) attach(delta *store.RunStep, version int) {
	if len(b.actions) > 0 || b.receipt != nil || b.incomplete {
		delta.BrowserAgentVersion = version
		delta.BrowserTraceIncomplete = b.incomplete
		delta.BrowserActions = b.actions
		if b.receipt != nil {
			delta.WorkflowReceipts = []browserflow.Receipt{*b.receipt}
		}
	}
}

// The trusted trace travels with the inner memo across job waits and lease
// takeover. Only the model-visible JSON is returned to the guest VM.
type browserMemo struct {
	Output json.RawMessage                 `json:"output"`
	Trace  *browserflow.BrowserActionTrace `json:"trace,omitempty"`
}

func isBrowserCall(name string) bool {
	action, ok := strings.CutPrefix(name, "computer_browser_")
	return ok && hands.IsSemanticAction(action)
}
