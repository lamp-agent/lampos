package gateway

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
)

// controlComputerMutation runs in Runtime. The caller is the Gateway workload,
// and the mutation ID belongs to this manual scope, never a tool job.
func (s *service) controlComputerMutation(ctx context.Context, method string, q controlRequest) error {
	if q.Owner.Validate() != nil || !hands.ValidSessionID(q.ID) || !hands.ValidMaintenanceID(q.MutationID) {
		return api.ErrInvalid
	}
	desktop, _ := hands.DesktopPermission("stream")
	switch q.ControlScope {
	case desktop, hands.PurgeWorkspaceScope, hands.ResetComputerScope:
	default:
		return api.ErrForbidden
	}
	if s.repo == nil {
		return errWorkbenchUnavailable
	}
	key := "manual:" + q.ControlScope + ":" + q.MutationID
	switch method {
	case "FinishComputerMutation":
		// Revocation must not prevent releasing this exact writer. The store
		// still checks immutable ownership, including for archived tasks.
		return s.repo.FinishJobMutation(ctx, q.Owner, q.ID, key)
	case "BeginComputerMutation":
		if _, err := s.computerControlSession(ctx, q); err != nil {
			return err
		}
		if q.ControlScope == desktop {
			// Computerd caps desktop leases at 30 minutes from issuance.
			// The connection is already open. Bound leaked fences after a
			// gateway crash, allowing a further minute for clock skew.
			return s.repo.BeginBoundedMutation(ctx, q.Owner, q.ID, key, time.Now().Add(31*time.Minute))
		}
		return s.repo.BeginJobMutation(ctx, q.Owner, q.ID, key)
	default:
		return api.ErrInvalid
	}
}

func (s *service) beginComputerMutation(ctx context.Context, owner api.Scope, operation string) (func(), error) {
	manual, ok := ctx.Value(manualControlKey{}).(manualControl)
	if !ok || manual.owner != owner {
		return nil, api.ErrForbidden
	}
	q := controlRequest{Owner: owner, ID: manual.session, ControlScope: manual.scope, MutationID: operation}
	change := func(ctx context.Context, method string) error {
		if s.brain != nil && !s.roles.Harness {
			_, err := s.brain.control(ctx, method, q)
			return err
		}
		return s.controlComputerMutation(ctx, method, q)
	}
	if err := change(ctx, "BeginComputerMutation"); err != nil {
		return nil, err
	}
	return func() {
		// Disconnects cancel the public request first. A cleanup error must
		// never cause a completed desktop operation to be submitted again.
		done, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := change(done, "FinishComputerMutation"); err != nil {
			slog.WarnContext(done, "manual computer mutation remains fenced", "scope", manual.scope)
		}
	}, nil
}

func (s *service) maintainWorkspace(ctx context.Context, owner api.Scope, key string, run func() error) error {
	finish, err := s.beginComputerMutation(ctx, owner, key)
	if err != nil {
		return err
	}
	err = run()
	// A missing response cannot establish completion. Retain the fence until
	// an authenticated retry of the same maintenance operation resolves it.
	var status hands.StatusError
	if err == nil || errors.As(err, &status) && !status.Temporary() ||
		errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrForbidden) {
		finish()
	}
	return err
}
