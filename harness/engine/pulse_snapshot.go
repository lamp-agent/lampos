package engine

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// Called only on the analysis step, after the lease, quota and personal
// profile have been established. Never persist a copy in the checkpoint.
func (s *runStep) readPulseSnapshot(ctx context.Context, allowed []string) error {
	if s.c.ModelStep != 1 || len(allowed) == 0 {
		return api.ErrForbidden
	}
	if err := chargeTool(ctx, api.ToolIdempotencyKey(s.run.ID, s.c.ModelStep, "scheduled-snapshot")); err != nil {
		return err
	}
	evidence, err := s.h.cfg.PulseSnapshot(ctx, s.in.SnapshotRevision, allowed)
	if err != nil {
		return err
	}
	if len(evidence) < 3 || len(evidence) > 16<<10 || evidence[0] != '[' || !json.Valid(evidence) {
		return api.ErrInvalid
	}
	// pulseWindow wraps this input as external_events. The projection layer
	// persists its IFC provenance before any model receives the data.
	s.in.Events = evidence
	return nil
}
