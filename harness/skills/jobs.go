package skills

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

type JobExecutor interface {
	StartSkillJob(context.Context, api.Scope, string, string, ScriptRequest) (hands.JobReceipt, error)
	GetSkillJob(context.Context, api.Scope, string, string) (hands.JobReceipt, error)
}

type scriptVersionKey struct{}

// WithScriptVersion selects the version recorded in the fenced dispatch intent.
func WithScriptVersion(ctx context.Context, digest string) context.Context {
	return context.WithValue(ctx, scriptVersionKey{}, digest)
}

func (r *Registry) jobExecutor(ctx context.Context, owner api.Scope, call providers.ToolCall) (JobExecutor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if call.Name != "run_skill_script" {
		return nil, api.ErrForbidden
	}
	executor, ok := r.executor.(JobExecutor)
	if !ok {
		return nil, fmt.Errorf("%w: asynchronous script execution unavailable", api.ErrForbidden)
	}
	return executor, nil
}

func (r *Registry) StartJob(ctx context.Context, owner api.Scope, sessionID, operationID string, allowed []string, call providers.ToolCall) (hands.JobReceipt, error) {
	executor, err := r.jobExecutor(ctx, owner, call)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	digest, _ := ctx.Value(scriptVersionKey{}).(string)
	script, err := r.resolveScript(ctx, allowed, call, digest)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	if err := script.checkGrant(ctx); err != nil {
		return hands.JobReceipt{}, err
	}
	job, err := executor.StartSkillJob(ctx, owner, sessionID, operationID, script)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	return checkedJob(script, job)
}

func (r *Registry) PollJob(ctx context.Context, owner api.Scope, sessionID, jobID string, allowed []string, call providers.ToolCall) (hands.JobReceipt, error) {
	executor, err := r.jobExecutor(ctx, owner, call)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	digest, _ := ctx.Value(scriptVersionKey{}).(string)
	script, err := r.resolveScript(ctx, allowed, call, digest)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	if err := script.checkGrant(ctx); err != nil {
		return hands.JobReceipt{}, err
	}
	job, err := executor.GetSkillJob(ctx, owner, sessionID, jobID)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	if job.ID != jobID {
		return hands.JobReceipt{}, api.ErrConflict
	}
	if r.sandboxPolicy != "" && job.BundleDigest != script.BundleDigest {
		return hands.JobReceipt{}, api.ErrUnauthorizedForAgent
	}
	return checkedJob(script, job)
}

func checkedJob(script ScriptRequest, job hands.JobReceipt) (hands.JobReceipt, error) {
	lane := hands.WorkerLane
	if script.Sandbox == "personal_computer" {
		lane = hands.PersonalLane
	}
	if job.ID == "" || job.Skill != script.Skill || job.Path != script.Path || job.Lane != lane || job.BrowserWorkflow != script.BrowserWorkflow ||
		job.Action != "script" || !skillbundle.ValidDigest(script.BundleDigest) || job.BundleDigest != script.BundleDigest || job.SourceHash != hands.BundleScriptFingerprint(script.BundleDigest, script.Path) {
		return hands.JobReceipt{}, fmt.Errorf("%w: script receipt does not match its declaration", api.ErrConflict)
	}
	job.Data = nil
	if job.Result != nil && job.Result.Workflow != nil && !script.BrowserWorkflow {
		return hands.JobReceipt{}, api.ErrConflict
	}
	if script.BrowserWorkflow && (job.Status == hands.JobSucceeded || job.Status == hands.JobFailed && job.Result != nil && job.Result.Workflow != nil) {
		if err := verifyWorkflowResult(script, job.Result); err != nil {
			return hands.JobReceipt{}, err
		}
		if (job.Status == hands.JobSucceeded) != (job.Result.ExitCode == 0) {
			return hands.JobReceipt{}, api.ErrConflict
		}
		job.Result = &hands.Result{Workflow: job.Result.Workflow, ExitCode: job.Result.ExitCode}
		return job, nil
	}
	switch job.Status {
	case hands.JobFailed, hands.JobInterrupted, hands.JobRunning, hands.JobCanceled:
		job.Result = nil
	case hands.JobSucceeded:
		raw, err := JobOutput(job)
		if err != nil {
			return hands.JobReceipt{}, err
		}
		if _, err = checkedScriptOutput(raw, script.Source); err != nil {
			return hands.JobReceipt{}, fmt.Errorf("%w: invalid sandbox result", api.ErrInvalid)
		}
		// Skills expose their JSON stdout to the model. Diagnostics stay on Hands.
		job.Result = &hands.Result{Stdout: string(raw)}
	default:
		return hands.JobReceipt{}, fmt.Errorf("%w: unknown job status", api.ErrInvalid)
	}
	return job, nil
}

func JobOutput(job hands.JobReceipt) (json.RawMessage, error) {
	return JobOutputWithLimit(job, 0)
}

// JobOutputWithLimit keeps a validated workflow handoff visible to the model.
// Ordinary script output is still handled by the standard artifact policy.
func JobOutputWithLimit(job hands.JobReceipt, limit int) (json.RawMessage, error) {
	if job.BrowserWorkflow {
		if job.Result == nil || job.Result.Truncated || job.Result.Workflow == nil || job.Result.Workflow.Validate() != nil ||
			job.Result.Workflow.Digest != job.BundleDigest ||
			!(job.Status == hands.JobSucceeded && job.Result.ExitCode == 0 && job.Result.Workflow.Outcome == browserflow.FastSuccess ||
				job.Status == hands.JobFailed && job.Result.ExitCode == browserflow.ExitDOMDrift && job.Result.Workflow.Outcome == browserflow.DOMDriftFallback) {
			return nil, api.ErrConflict
		}
		return workflowOutput(*job.Result.Workflow, limit)
	}
	if job.Status != hands.JobSucceeded || job.Result == nil || job.Result.Workflow != nil || job.Result.ExitCode != 0 || job.Result.Truncated {
		return nil, fmt.Errorf("%w: unsuccessful or incomplete skill output", api.ErrInvalid)
	}
	raw := json.RawMessage(strings.TrimSpace(job.Result.Stdout))
	if len(raw) == 0 {
		return json.RawMessage("null"), nil
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("%w: skill stdout must contain one JSON value", api.ErrInvalid)
	}
	return raw, nil
}
