package skills

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/providers"
)

// BrowserWorkflowExecutor preserves the authenticated result channel. Script
// stdout cannot opt an ordinary script into workflow recovery.
type BrowserWorkflowExecutor interface {
	RunBrowserWorkflow(context.Context, api.Scope, ScriptRequest) (hands.Result, error)
}

type workflowGrantKey struct{}
type workflowGrant struct {
	digest      string
	inlineLimit int
	report      func(browserflow.Receipt) error
}

// WithWorkflowGrant binds the dispatch to the exact bundle checked by the
// harness. Neither the model nor a changed catalog can set the workflow bit.
func WithWorkflowGrant(ctx context.Context, digest string, inlineLimit int, report func(browserflow.Receipt) error) context.Context {
	return context.WithValue(ctx, workflowGrantKey{}, workflowGrant{digest: digest, inlineLimit: inlineLimit, report: report})
}

func (q ScriptRequest) checkGrant(ctx context.Context) error {
	grant, _ := ctx.Value(workflowGrantKey{}).(workflowGrant)
	if q.BrowserWorkflow && (q.workflow == nil || q.Sandbox != hands.PersonalLane || q.BundleDigest != grant.digest || grant.digest == "") || !q.BrowserWorkflow && grant.digest != "" {
		return api.ErrUnauthorizedForAgent
	}
	return nil
}

// BrowserWorkflow returns a newly decoded manifest from the immutable bundle
// and validates the proposed input before a charge, approval or submission.
func (r *Registry) BrowserWorkflow(ctx context.Context, allowed []string, c providers.ToolCall) (browserflow.Manifest, string, error) {
	if c.Name != "run_skill_script" {
		return browserflow.Manifest{}, "", nil
	}
	q, err := r.resolveScript(ctx, allowed, c, "")
	if err != nil {
		return browserflow.Manifest{}, "", err
	}
	if q.workflow == nil {
		return browserflow.Manifest{}, "", nil
	}
	return *q.workflow, q.BundleDigest, nil
}

func (r *Registry) runWorkflow(ctx context.Context, owner api.Scope, q ScriptRequest) (json.RawMessage, error) {
	exec, ok := r.executor.(BrowserWorkflowExecutor)
	grant, _ := ctx.Value(workflowGrantKey{}).(workflowGrant)
	key := api.ToolIdempotencyKeyFromContext(ctx)
	if !ok || grant.report == nil || key == "" {
		return nil, api.ErrForbidden
	}
	result, err := exec.RunBrowserWorkflow(ctx, owner, q)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: browser workflow unavailable", api.ErrInvalid)
	}
	if err := verifyWorkflowResult(q, &result); err != nil {
		return nil, err
	}
	receipt := *result.Workflow
	if receipt.OperationID != key {
		return nil, api.ErrConflict
	}
	if err := grant.report(receipt); err != nil {
		return nil, err
	}
	return workflowOutput(receipt, grant.inlineLimit)
}

func verifyWorkflowResult(q ScriptRequest, result *hands.Result) error {
	if !q.BrowserWorkflow || q.workflow == nil || result == nil || result.Workflow == nil || result.Truncated {
		return api.ErrInvalid
	}
	r := result.Workflow
	if r.Digest != q.BundleDigest || r.Validate() != nil || r.OperationID == "" || r.CompletedSteps > len(q.workflow.Steps) || len(r.Trace) != r.CompletedSteps {
		return api.ErrConflict
	}
	switch r.Outcome {
	case browserflow.FastSuccess:
		if result.ExitCode != 0 || r.CompletedSteps != len(q.workflow.Steps) {
			return api.ErrConflict
		}
	case browserflow.DOMDriftFallback:
		if result.ExitCode != browserflow.ExitDOMDrift || !q.workflow.FallbackOnDrift || r.FailedStep != r.CompletedSteps+1 || r.FailedStep > len(q.workflow.Steps) {
			return api.ErrConflict
		}
	default:
		return api.ErrInvalid
	}
	if r.CurrentURL != "" {
		u, err := url.Parse(r.CurrentURL)
		if err != nil || !slices.Contains(q.TargetDomains, strings.ToLower(u.Host)) {
			return api.ErrConflict
		}
	}
	for i, a := range r.Trace {
		if a.OperationID != browserflow.StepOperationID(r.OperationID, i+1) || a.Action != q.workflow.Steps[i].Action || !slices.Contains(q.TargetDomains, a.TargetDomain) {
			return api.ErrConflict
		}
	}
	return nil
}

func workflowOutput(r browserflow.Receipt, limit int) (json.RawMessage, error) {
	// Do not expose internal traces, hashed values, job IDs or process output.
	out := map[string]any{"status": "COMPLETED", "completed_steps": r.CompletedSteps, "current_url": r.CurrentURL}
	if r.Outcome == browserflow.DOMDriftFallback {
		out["status"] = "FALLBACK_TO_INTERACTIVE_BROWSER"
		out["failed_step"] = r.FailedStep
		out["dom_hint"] = r.DOMHint
		out["screenshot_path"] = r.ScreenshotPath
		out["action_unconfirmed"] = r.ActionUnconfirmed
		instructions := "Continue with authorized interactive computer_browser_* tools in this session's current tab. Inspect the current page. Do not restart the workflow or repeat completed actions. "
		if r.ActionUnconfirmed {
			instructions += "The failed step was dispatched and may already have taken effect. Verify the result on this page before continuing. Do not retry blindly. If the outcome is uncertain, ask the user for confirmation before retrying."
		} else {
			instructions += "Resume at failed_step and verify each remaining action."
		}
		out["instructions"] = instructions
	}
	raw, err := json.Marshal(out)
	if err != nil || limit <= 0 || len(raw) <= limit {
		return raw, err
	}
	// A generic artifact summary would hide the control status. Preserve the
	// current tab and safety decision even with a small inline result budget.
	if r.Outcome == browserflow.DOMDriftFallback {
		delete(out, "screenshot_path")
		delete(out, "dom_hint")
		out["instructions"] = "Inspect the current tab. Resume at failed_step without repeating completed actions."
		if r.ActionUnconfirmed {
			out["instructions"] = "Check the current tab. Do not retry blindly. If uncertain, ask the user for confirmation."
		}
		raw, err = json.Marshal(out)
		if err != nil || len(raw) <= limit {
			return raw, err
		}
	}
	// Very long paths are optional for a same-tab handoff. The full sanitized
	// URL remains on the verified receipt.
	delete(out, "current_url")
	return json.Marshal(out)
}
