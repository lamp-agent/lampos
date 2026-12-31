package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
)

// Implementations resolve the authenticated owner to its assigned Hands host.
type RemoteJobTools interface {
	StartToolJob(context.Context, api.Scope, string, string, providers.ToolCall) (hands.JobReceipt, error)
	PollToolJob(context.Context, api.Scope, string, string, providers.ToolCall) (hands.JobReceipt, error)
}

type remoteSkillJobs interface {
	StartJob(context.Context, api.Scope, string, string, []string, providers.ToolCall) (hands.JobReceipt, error)
	PollJob(context.Context, api.Scope, string, string, []string, providers.ToolCall) (hands.JobReceipt, error)
}

func (s *runStep) remoteKind(name string) bool { return toolRoute(name) == jobRoute }

// A missing job ID does not rule out a committed Start. A replacement
// worker can encounter the dispatch intent before the first reply was saved.
type jobAttempt struct {
	op, jobID string
	replay    bool
}

func (a jobAttempt) unresolved() bool { return a.jobID != "" || a.replay }

func (s *runStep) requestJob(ctx context.Context, c providers.ToolCall, attempt jobAttempt) (hands.JobReceipt, error) {
	id := tools.Go
	if c.Name == "run_skill_script" {
		id = tools.Skill
	}
	return s.h.cfg.ToolPacks.DispatchJob(ctx, id, func(active context.Context) (hands.JobReceipt, error) {
		return s.requestFencedJob(active, c, attempt)
	})
}

func (s *runStep) requestFencedJob(ctx context.Context, c providers.ToolCall, attempt jobAttempt) (hands.JobReceipt, error) {
	op, jobID := attempt.op, attempt.jobID
	// A human decision and a durable dispatch checkpoint may separate policy
	// resolution from this RPC. Check the current revision again at the boundary.
	if err := s.h.checkAgentRevision(ctx, s.session, s.profile); err != nil {
		return hands.JobReceipt{}, err
	}
	if err := s.h.cfg.Durable.CheckRunLease(ctx, s.run); err != nil {
		return hands.JobReceipt{}, err
	}
	if err := s.beforeWorkspaceMutation(ctx, c); err != nil {
		return hands.JobReceipt{}, err
	}
	ctx = harness.WithToolSession(ctx, s.session)
	ctx = skills.WithComputerAccess(ctx, s.profile.ComputerAccess)
	if c.Name == "run_skill_script" {
		var bindErr error
		c, bindErr = s.bindAnalysisJob(ctx, c, op)
		if bindErr != nil {
			return hands.JobReceipt{}, bindErr
		}
		w, err := s.h.workflow(ctx, s.profile, c)
		if err != nil {
			return hands.JobReceipt{}, err
		}
		if w != nil {
			if s.c.ToolIntent == nil || w.digest != s.c.ToolIntent.BundleDigest {
				return hands.JobReceipt{}, api.ErrForbidden
			}
			ctx = skills.WithWorkflowGrant(ctx, w.digest, s.h.cfg.MaxInlineToolBytes, nil)
		}
		reg, ok := s.h.skillRegistry(s.profile).(remoteSkillJobs)
		if !ok {
			return hands.JobReceipt{}, fmt.Errorf("%w: asynchronous skill runner unavailable", api.ErrInvalid)
		}
		return s.fencedJob(ctx, attempt, func() (hands.JobReceipt, error) {
			if jobID == "" {
				return reg.StartJob(ctx, s.run.Owner, s.run.SessionID, op, s.profile.SkillNames, c)
			}
			return reg.PollJob(ctx, s.run.Owner, s.run.SessionID, jobID, s.profile.SkillNames, c)
		})
	}
	tools := s.h.cfg.RemoteTools
	if tools == nil {
		return hands.JobReceipt{}, fmt.Errorf("%w: asynchronous computer service unavailable", api.ErrInvalid)
	}
	return s.fencedJob(ctx, attempt, func() (hands.JobReceipt, error) {
		if jobID == "" {
			return tools.StartToolJob(ctx, s.run.Owner, s.run.SessionID, op, c)
		}
		return tools.PollToolJob(ctx, s.run.Owner, s.run.SessionID, jobID, c)
	})
}

func (s *runStep) remoteReceipt(ctx context.Context, c providers.ToolCall, attempt jobAttempt) (hands.JobReceipt, error) {
	jobID := attempt.jobID
	job, err := s.requestJob(ctx, c, attempt)
	if errors.Is(err, errCheckpointIO) || errors.Is(err, store.ErrStaleLeaseFence) || errors.Is(err, errSnapshotUnavailable) {
		return job, err
	}
	var response hands.StatusError
	rejected := errors.As(err, &response) && !response.Temporary()
	if errors.Is(err, api.ErrConflict) || attempt.unresolved() && (errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrToolNotDispatched) || rejected) {
		// A mismatched operation or a missing previously observed job cannot
		// establish the original outcome. Never invite a fresh model call.
		return job, errToolOutcomeUnknown
	}
	if err != nil && toolFault(err).Category() == fault.CapacityExhausted {
		return job, err
	}
	if rejected && response.Code >= 500 {
		return job, fault.New(fault.InternalInvariant, err)
	}
	if rejected && !errors.Is(err, api.ErrForbidden) && !errors.Is(err, api.ErrInvalid) {
		return job, fmt.Errorf("%w: Hands rejected job request", api.ErrInvalid)
	}
	var transport api.TransportError
	if errors.As(err, &transport) {
		return job, fault.Transport(err)
	}
	if err == nil && (job.ID == "" || jobID != "" && job.ID != jobID) {
		return job, errToolOutcomeUnknown
	}
	// A repeated terminal receipt is not progress when the final workspace
	// capture still fails. Only a running job or a committed tool can reset
	// the backoff, otherwise a busy guest would spin forever.
	if err == nil && job.Status == hands.JobRunning {
		s.c.RemoteFailures = 0
	}
	return job, err
}

func (s *runStep) remoteOutput(c providers.ToolCall, job hands.JobReceipt) (json.RawMessage, error) {
	if c.Name == "run_skill_script" {
		return skills.JobOutputWithLimit(job, s.h.cfg.MaxInlineToolBytes)
	}
	return hands.DesktopJobOutput(job)
}

func (s *runStep) remote(ctx context.Context, c providers.ToolCall) error {
	if digest := s.c.ToolIntent.BundleDigest; digest != "" {
		ctx = skills.WithScriptVersion(ctx, digest)
	}
	job, err := s.remoteReceipt(ctx, c, jobAttempt{
		op: s.c.ToolIntent.Key, jobID: s.c.JobID,
		replay: s.c.RemoteFailures > 0 || s.c.IntentEpoch != s.run.LeaseEpoch,
	})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errCheckpointIO) || errors.Is(err, errSnapshotUnavailable) || errors.Is(err, store.ErrStaleLeaseFence) {
			return err
		}
		if errors.Is(err, errToolOutcomeUnknown) {
			return err
		}
		if toolFault(err).Category() == fault.TransientUpstream {
			return s.waitRemoteRetry(ctx, s.c.JobID)
		}
		return s.toolError(ctx, c, err)
	}
	// Pin even a job that finished during Start. If its final workspace
	// checkpoint must be retried, poll the same job instead of starting it.
	s.c.JobID = job.ID
	switch job.Status {
	case hands.JobRunning:
		return s.waitRemote(ctx, job.ID)
	case hands.JobInterrupted:
		return errToolOutcomeUnknown
	case hands.JobCanceled:
		return api.ErrRunCanceled
	case hands.JobFailed:
		if c.Name != "run_skill_script" || !job.BrowserWorkflow || job.Result == nil || job.Result.Workflow == nil {
			return s.toolError(ctx, c, fault.New(fault.CognitiveRecoverable, errors.New("computer job failed")))
		}
	case hands.JobSucceeded:
	default:
		return errors.New("unknown computer job status")
	}
	if c.Name == "run_skill_script" && job.BrowserWorkflow {
		if err := s.acceptWorkflow(ctx, c, job); err != nil {
			return errToolOutcomeUnknown
		}
	}
	if isBrowserCall(c.Name) {
		if err := s.collectAction(c, s.c.ToolIntent.Key, job.Trace); err != nil {
			return errToolOutcomeUnknown
		}
	}
	raw, err := s.remoteOutput(c, job)
	if err != nil {
		return s.toolError(ctx, c, err)
	}
	raw, err = s.recordAnalysisJob(ctx, c, job, raw)
	if err != nil {
		return err
	}
	if err := observeIFCOutput(ctx, c.Name, raw); err != nil {
		return err
	}
	s.h.recordActivity(ctx, s.profile, c, raw, nil, job.Status == hands.JobSucceeded)
	short, err := s.inlineResult(ctx, c.Name, raw)
	if err != nil {
		return err
	}
	return s.finishTool(ctx, c, short, receipt(ctx, c.ID))
}
