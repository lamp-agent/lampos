package gateway

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/providers"
)

func (h *handsAdapter) StartSkillJob(ctx context.Context, owner api.Scope, sessionID, operationID string, script skills.ScriptRequest) (hands.JobReceipt, error) {
	client, err := h.forOwner(owner)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	run, err := declaredRunRequest(ctx, owner, sessionID, script)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	if run.BrowserWorkflow {
		if run.OperationID != "" && run.OperationID != operationID {
			return hands.JobReceipt{}, api.ErrConflict
		}
		run.OperationID = operationID
	}
	req := hands.StartJobRequest{SessionID: sessionID, OperationID: operationID, Run: run}
	job, err := client.AttachOrStartJob(ctx, owner, req)
	if err == nil && !jobAgentMatches(job, run.AgentID, run.AgentVersion) {
		return hands.JobReceipt{}, api.ErrConflict
	}
	return job, err
}

func (h *handsAdapter) GetSkillJob(ctx context.Context, owner api.Scope, sessionID, jobID string) (hands.JobReceipt, error) {
	session, err := executionSession(ctx, owner, sessionID)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	client, err := h.forOwner(owner)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	job, err := client.GetJob(ctx, owner, hands.GetJobRequest{SessionID: sessionID, JobID: jobID})
	if err == nil && (job.ID != jobID || !jobAgentMatches(job, session.AgentID, session.AgentVersion)) {
		return hands.JobReceipt{}, api.ErrConflict
	}
	if err == nil && job.Lane == hands.PersonalLane {
		err = pinPersonalComputer(ctx, owner)
	}
	return job, err
}

var _ skills.JobExecutor = (*handsAdapter)(nil)

func jobAgentMatches(job hands.JobReceipt, id string, version int) bool {
	wanted, v, err := api.NormalizeAgentRef(id, version)
	got, actual, receiptErr := api.NormalizeAgentRef(job.AgentID, job.AgentVersion)
	return err == nil && receiptErr == nil && wanted == got && v == actual
}

func (o operationalTools) jobCommand(owner api.Scope, call providers.ToolCall) (*hands.Client, hands.DesktopRequest, error) {
	if o.hands == nil {
		return nil, hands.DesktopRequest{}, api.ErrForbidden
	}
	if !hands.IsJobDesktopAction(computerTools[call.Name].action) {
		return nil, hands.DesktopRequest{}, api.ErrForbidden
	}
	req, err := desktopToolRequest(call.Name, call.Arguments)
	if err != nil {
		return nil, hands.DesktopRequest{}, err
	}
	client, err := o.hands.forOwner(owner)
	return client, req, err
}

func checkedCommandJob(req hands.DesktopRequest, job hands.JobReceipt) (hands.JobReceipt, error) {
	if job.ID == "" || !jobAgentMatches(job, req.AgentID, req.AgentVersion) || job.Lane != hands.PersonalLane || job.Action != req.Action ||
		job.CommandHash != hands.DesktopJobFingerprint(req) || job.Skill != "" {
		return hands.JobReceipt{}, api.ErrConflict
	}
	switch job.Status {
	case hands.JobRunning, hands.JobFailed, hands.JobInterrupted, hands.JobCanceled:
		job.Result, job.Data, job.Trace = nil, nil, nil
	case hands.JobSucceeded:
		if err := req.ValidateTrace(job.Trace); err != nil {
			return hands.JobReceipt{}, err
		}
		if _, err := hands.DesktopJobOutput(job); err != nil {
			return hands.JobReceipt{}, err
		}
	default:
		return hands.JobReceipt{}, api.ErrInvalid
	}
	return job, nil
}

func (o operationalTools) StartToolJob(ctx context.Context, owner api.Scope, sessionID, operationID string, call providers.ToolCall) (hands.JobReceipt, error) {
	client, req, err := o.jobCommand(owner, call)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	if err := bindDesktopSession(ctx, owner, sessionID, &req); err != nil {
		return hands.JobReceipt{}, err
	}
	if hands.IsBrowserJob(req.Action) {
		if req.OperationID != "" && req.OperationID != operationID {
			return hands.JobReceipt{}, api.ErrConflict
		}
		req.OperationID = operationID
	}
	if err := pinPersonalComputer(ctx, owner); err != nil {
		return hands.JobReceipt{}, err
	}
	job, err := client.AttachOrStartJob(ctx, owner, hands.StartJobRequest{SessionID: sessionID, OperationID: operationID, Desktop: &req})
	if err != nil {
		return hands.JobReceipt{}, err
	}
	return checkedCommandJob(req, job)
}

func (o operationalTools) PollToolJob(ctx context.Context, owner api.Scope, sessionID, jobID string, call providers.ToolCall) (hands.JobReceipt, error) {
	client, req, err := o.jobCommand(owner, call)
	if err != nil {
		return hands.JobReceipt{}, err
	}
	if err := bindDesktopSession(ctx, owner, sessionID, &req); err != nil {
		return hands.JobReceipt{}, err
	}
	if err := pinPersonalComputer(ctx, owner); err != nil {
		return hands.JobReceipt{}, err
	}
	job, err := client.GetJob(ctx, owner, hands.GetJobRequest{SessionID: sessionID, JobID: jobID})
	if err != nil {
		return hands.JobReceipt{}, err
	}
	if job.ID != jobID {
		return hands.JobReceipt{}, api.ErrConflict
	}
	return checkedCommandJob(req, job)
}
