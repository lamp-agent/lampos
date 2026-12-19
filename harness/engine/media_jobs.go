package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/trace"
)

// Reading a large reference may outlive a lease or an Agent publication.
// Recheck the billable dispatch at the adapter boundary after preparing input.
func (h *DynamicHarness) mediaDispatchContext(ctx context.Context, s harness.Session, p HarnessProfile) context.Context {
	return media.WithPollFence(ctx, func() error {
		if err := h.checkAgentRevision(ctx, s, p); err != nil {
			return err
		}
		if permit, ok := ctx.Value(approvedDispatchKey{}).(dispatchAuthorization); ok {
			return h.cfg.Durable.CheckRunLease(ctx, permit.run)
		}
		return ctx.Err()
	})
}

func videoCall(c providers.ToolCall) bool {
	if c.Name != "generate_media" {
		return false
	}
	var arg struct {
		Modality string `json:"modality"`
	}
	return json.Unmarshal([]byte(c.Arguments), &arg) == nil && arg.Modality == "video"
}
func (s *runStep) dispatchClass(ctx context.Context, c providers.ToolCall) (api.SideEffectClass, error) {
	if videoCall(s.effectiveCall(c)) {
		return api.Idempotent, nil
	}
	return s.h.toolClass(ctx, s.session.Owner, s.profile, c.Name)
}
func (s *runStep) videoJob(ctx context.Context, c providers.ToolCall) error {
	i := s.c.ToolIntent
	db, ok := s.h.cfg.Durable.(store.MediaJobStore)
	if !ok || s.h.cfg.Media == nil || i == nil || i.MediaRoute == "" {
		return s.toolError(ctx, c, api.ErrForbidden)
	}
	if s.c.JobID != "" {
		if s.c.JobID != i.Key {
			return errInvalidCheckpoint
		}
		data, err := db.MediaResult(ctx, s.run, i.Key)
		if err != nil {
			return err
		}
		s.outputArtifact = generatedOutput(data)
		return s.finishTool(ctx, c, data, activity{})
	}
	id, err := s.h.cfg.Media.StartVideo(s.h.mediaDispatchContext(ctx, s.session, s.profile), s.session, c, i.Key, i.MediaRoute)
	if err != nil {
		if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrQuotaExceeded) {
			return s.toolError(ctx, c, err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A submission response can be lost after acceptance. Replay only against
		// the same pinned endpoint, which explicitly guarantees operation-key dedup.
		if time.Since(time.Unix(i.MediaStartedUnix, 0)) > 24*time.Hour {
			return s.toolError(ctx, c, errors.New("video submission expired"))
		}
		return s.waitRemoteRetry(ctx, "")
	}
	j := &store.MediaJob{Operation: i.Key, RunID: s.run.ID, SessionID: s.session.ID, Owner: s.run.Owner, AgentID: s.profile.AgentID, AgentVersion: s.profile.AgentVersion, Route: i.MediaRoute, ProviderJobID: id, ToolCallID: c.ID, StepNo: s.c.ModelStep}
	s.c.JobID = i.Key
	return s.commit(ctx, store.RunStep{Status: store.RunWaitingRemoteJob, PendingRemoteJobID: i.Key, PendingMediaJob: j}, nil)
}

type mediaPollAccess struct {
	session       harness.Session
	parent, state string
}

func (h *DynamicHarness) mediaAccess(ctx context.Context, db store.MediaJobStore, j store.MediaJob) (mediaPollAccess, error) {
	var zero mediaPollAccess
	if err := db.CheckMediaClaim(ctx, j); err != nil {
		return zero, err
	}
	r, err := h.cfg.Durable.GetRun(ctx, j.Owner, j.RunID)
	if err != nil {
		return zero, err
	}
	if r.SessionID != j.SessionID || r.Status != store.RunWaitingRemoteJob || r.PendingRemoteJobID != j.Operation {
		return zero, store.ErrStaleLeaseFence
	}
	session, err := h.cfg.Store.Get(ctx, j.Owner, j.SessionID)
	if err != nil {
		return zero, err
	}
	if session.AgentID != j.AgentID || session.AgentVersion != j.AgentVersion {
		return zero, api.ErrUnauthorizedForAgent
	}
	if session.AppID != "" {
		var input RunInput
		if json.Unmarshal(r.Input, &input) != nil || input.Participant == nil || input.Participant.Validate() != nil {
			return zero, api.ErrForbidden
		}
		ctx = api.WithInitiatingParticipant(ctx, *input.Participant)
		if err = store.AuthorizeSessionParticipant(ctx, h.cfg.Store, session); err != nil {
			return zero, err
		}
	}
	var opts RunOverrides
	if err = json.Unmarshal(r.Overrides, &opts); err != nil {
		return zero, api.ErrInvalid
	}
	p, _, err := h.sessionProfile(ctx, session, opts)
	if err != nil {
		return zero, err
	}
	if p.AgentID != j.AgentID || p.AgentVersion != j.AgentVersion || !p.GrantsTool("generate_media") {
		return zero, api.ErrUnauthorizedForAgent
	}
	parent, state := r.InvocationTrace()
	return mediaPollAccess{session: session, parent: parent, state: state}, nil
}

// PollMedia polls at most one due job. A scheduler replica calls this on a
// dedicated lane. No runtime turn worker, session writer or SQL transaction
// is held while waiting for a provider or moving an artifact.
func (h *DynamicHarness) PollMedia(ctx context.Context) (bool, error) {
	select {
	case h.mediaPollSlots <- struct{}{}:
		defer func() { <-h.mediaPollSlots }()
	case <-ctx.Done():
		return false, ctx.Err()
	default:
		return false, nil
	}
	db, ok := h.cfg.Durable.(store.MediaJobStore)
	if !ok {
		return false, nil
	}
	j, err := db.ClaimMediaJob(ctx, 90*time.Second)
	if err != nil || j == nil {
		return false, err
	}
	work, cancel := context.WithTimeout(ctx, 70*time.Second)
	defer cancel()
	access, err := h.mediaAccess(work, db, *j)
	var result json.RawMessage
	state := ""
	if errors.Is(err, store.ErrStaleLeaseFence) {
		return true, nil
	}
	if time.Since(j.CreatedAt) >= 24*time.Hour {
		err = nil
		result = json.RawMessage(`{"status":"ERROR","error":"video job expired"}`)
	} else if h.cfg.Media == nil {
		err = api.ErrForbidden
	} else if err == nil {
		// Polling is admitted by a separate scheduler request. Reconnect
		// to the parked invocation after verifying ownership and the claim.
		var span trace.Span
		work = telemetry.Restore(work, access.parent, access.state)
		if telemetry.Enabled() {
			work = telemetry.WithAgentID(work, j.AgentID)
			work, span = telemetry.Start(work, "lamp.media.poll", telemetry.Run(j.RunID), telemetry.Step(j.StepNo))
			agentAttributes(span, access.session)
		}
		guarded := media.WithPollFence(work, func() error { _, e := h.mediaAccess(work, db, *j); return e })
		state, result, err = h.cfg.Media.PollVideo(guarded, access.session, j.Route, j.ProviderJobID, j.Operation)
		telemetry.End(span, err)
	}
	if ctx.Err() != nil {
		return true, ctx.Err()
	}
	if errors.Is(err, store.ErrStaleLeaseFence) {
		return true, nil
	}
	delay := time.Duration(0)
	switch {
	case len(result) > 0 && err == nil:
	case errors.Is(err, api.ErrUnauthorizedForAgent) || errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) || errors.Is(err, store.ErrNotFound):
		result = json.RawMessage(`{"status":"ERROR","error":"media job no longer authorized or available"}`)
	case err != nil:
		result = nil
		delay = min(time.Second<<min(j.Attempts, 6), time.Minute)
	case state == "PENDING":
		delay = 2 * time.Second
	default:
		result = json.RawMessage(`{"status":"ERROR","error":"video generation failed"}`)
	}
	if err = db.SettleMediaJob(ctx, *j, result, delay); errors.Is(err, store.ErrStaleLeaseFence) {
		return true, nil
	}
	if err == nil && len(result) > 0 {
		h.NotifyRunReady(ctx, j.Owner)
	}
	return true, err
}
