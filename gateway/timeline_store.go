package gateway

import (
	"context"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness/store"
)

func (s *service) timelineStore() wire.TimelineStore {
	db := s.repo
	if cache, ok := db.(*store.Cached); ok {
		db = cache.Repository
	}
	v, _ := db.(wire.TimelineStore)
	return v
}

func (s *service) acceptEdgeTimelineReceipt(ctx context.Context, o api.Scope, sid, opID, device, mount, stage string, cp wire.Checkpoint) (wire.Operation, error) {
	var zero wire.Operation
	db := s.timelineStore()
	if db == nil {
		return zero, errWorkbenchUnavailable
	}
	if s.edgeRegistry == nil {
		return zero, api.ErrForbidden
	}
	target, err := s.edgeRegistry.Binding(ctx, o, sid)
	if err != nil {
		return zero, err
	}
	if target.DeviceID != device || target.MountID != mount {
		return zero, api.ErrForbidden
	}
	if err = s.authorizeEdgeTimeline(ctx, o, sid, mount); err != nil {
		return zero, err
	}
	op, err := db.TimelineOperation(ctx, o, sid, opID)
	if err != nil {
		return zero, err
	}
	if op.Kind != wire.Rewind || op.Checkpoint == nil || op.Checkpoint.TargetKind != "CLIENT_EDGE" || op.Checkpoint.TargetID != mount {
		return zero, api.ErrForbidden
	}
	scoped := wire.WithOperation(ctx, opID)
	switch stage {
	case wire.SafetySaved:
		if cp.ID != wire.SafetyID(sid, opID) || cp.SessionID != sid || cp.TargetKind != "CLIENT_EDGE" || cp.TargetID != mount || cp.Kind != "PRE_REWIND_SAFETY" || cp.RunID != "" {
			return zero, api.ErrInvalid
		}
		if op.Stage != wire.Pending {
			saved, e := db.ResolveCheckpoint(ctx, o, sid, cp.SeqNo, cp.ID)
			if e != nil || op.SafetyCheckpointID != saved.ID || saved.ManifestDigest != cp.ManifestDigest {
				return zero, api.ErrConflict
			}
			return op, nil
		}
		if err = db.SaveCheckpoint(scoped, o, cp); err != nil {
			return zero, err
		}
		return db.AdvanceTimeline(scoped, o, sid, opID, wire.Pending, wire.SafetySaved, cp.ID)
	case wire.Restored:
		if cp.ID != op.Checkpoint.ID || cp.ManifestDigest != op.Checkpoint.ManifestDigest {
			return zero, api.ErrConflict
		}
		if op.Stage == wire.Completed {
			return op, nil
		}
		if op.Stage != wire.Restored {
			op, err = db.AdvanceTimeline(scoped, o, sid, opID, wire.SafetySaved, wire.Restored, "")
			if err != nil {
				return zero, err
			}
		}
		return db.AdvanceTimeline(scoped, o, sid, opID, wire.Restored, wire.Completed, "")
	default:
		return zero, api.ErrInvalid
	}
}
