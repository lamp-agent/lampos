package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
)

type stepMutationKey struct{}

// Synchronous handlers can finish a step from several different routes. The
// receipt path closes the writer before forgetting its operation key. Keep a
// deferred fallback for early exits, without a second storage round trip.
func bindStepMutation(ctx context.Context, finish func()) (context.Context, func()) {
	release := sync.OnceFunc(finish)
	return context.WithValue(ctx, stepMutationKey{}, release), release
}

func finishStepMutation(ctx context.Context) {
	if release, ok := ctx.Value(stepMutationKey{}).(func()); ok {
		release()
	}
}

// A write invalidates prior reads before dispatch and prevents new reads from
// being reused while the handler is in flight. Durable operations reuse the
// same writer key across lease replacement and idempotent retries.
func (h *DynamicHarness) mutation(ctx context.Context, s harness.Session, class api.SideEffectClass, key string) (func(), error) {
	if h.mutations == nil || class == api.ReadOnly {
		return func() {}, nil
	}
	var finish func(context.Context) error
	var err error
	if key == "" {
		finish, err = h.mutations.BeginMutation(ctx, s.Owner, s.ID)
	} else {
		err = h.mutations.BeginJobMutation(ctx, s.Owner, s.ID, key)
		finish = func(done context.Context) error { return h.mutations.FinishJobMutation(done, s.Owner, s.ID, key) }
	}
	if err != nil {
		return nil, fmt.Errorf("%w: begin tool mutation: %w", errCheckpointIO, err)
	}
	return func() { h.finishMutation(ctx, finish) }, nil
}

func (h *DynamicHarness) finishMutation(ctx context.Context, finish func(context.Context) error) {
	done, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := finish(done); err != nil {
		// Retain the fence on uncertain cleanup. Repeating a completed effect to
		// recover a cache optimization is never safe.
		h.cfg.Logger.WarnContext(done, "speculative reads remain fenced after tool completion", "error_kind", fmt.Sprintf("%T", err))
	}
}

// A lost start reply does not mean the job failed. Keep the writer through
// WAITING_TIMER / WAITING_REMOTE_JOB until a replica observes a terminal
// receipt, or the host explicitly refuses a new submission.
func (s *runStep) fencedJob(ctx context.Context, attempt jobAttempt, invoke func() (hands.JobReceipt, error)) (hands.JobReceipt, error) {
	op, jobID := attempt.op, attempt.jobID
	db := s.h.mutations
	if db == nil {
		return invoke()
	}
	if jobID == "" {
		if err := db.BeginJobMutation(ctx, s.session.Owner, s.session.ID, op); err != nil {
			return hands.JobReceipt{}, fmt.Errorf("%w: begin job mutation: %w", errCheckpointIO, err)
		}
	}
	job, err := invoke()
	var status hands.StatusError
	// A refusal describes this submission only. An earlier attempt may
	// already have committed, including when no job ID reached Runtime.
	refused := !attempt.unresolved() && !errors.Is(err, api.ErrConflict) && (errors.Is(err, api.ErrToolNotDispatched) || errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrForbidden) || errors.As(err, &status) && status.Code >= 400 && status.Code < 500 && !status.Temporary())
	terminal := err == nil && job.ID != "" && (jobID == "" || jobID == job.ID) && (job.Status == hands.JobSucceeded || job.Status == hands.JobInterrupted || job.Status == hands.JobFailed || job.Status == hands.JobCanceled)
	if refused || terminal {
		s.h.finishMutation(ctx, func(done context.Context) error { return db.FinishJobMutation(done, s.session.Owner, s.session.ID, op) })
	}
	return job, err
}
