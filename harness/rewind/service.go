// Package rewind coordinates retryable owner-requested changes to a conversation
// and its workspace. The database journals each boundary before the next RPC.
package rewind

import (
	"context"
	"errors"
	"reflect"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	wire "github.com/lamp-agent/lampos/api/rewind"
)

type Head struct {
	Active   uint64 `json:"active_head_seq_no"`
	Last     uint64 `json:"last_seq_no"`
	Revision uint64 `json:"lineage_revision"`
}
type Service struct {
	Store              wire.TimelineStore
	Head               func(context.Context, api.Scope, string) (Head, error)
	CancelRuns         func(context.Context, api.Scope, wire.Request) error
	Snapshot           func(context.Context, api.Scope, hands.SnapshotRequest) (hands.SnapshotResult, error)
	AuthorizeWorkspace func(context.Context, api.Scope, string, wire.Checkpoint) error
	NotFound           error
}

func (s Service) Execute(ctx context.Context, o api.Scope, q wire.Request) (wire.Operation, error) {
	var zero wire.Operation
	if err := q.Validate(); err != nil {
		return zero, err
	}
	op, err := s.Store.TimelineOperation(ctx, o, q.SessionID, q.OperationID)
	if err == nil {
		if !reflect.DeepEqual(op.Request, q) {
			return zero, api.ErrConflict
		}
	} else {
		if !errors.Is(err, s.NotFound) {
			return zero, err
		}
		head, e := s.Head(ctx, o, q.SessionID)
		if e != nil {
			return zero, e
		}
		if q.ExpectedHeadSeqNo != nil && head.Active != *q.ExpectedHeadSeqNo || q.ExpectedRevision != nil && head.Revision != *q.ExpectedRevision {
			return zero, api.ErrConflict
		}
		if q.TargetSeqNo > head.Last || q.Kind == wire.Fork && q.TargetSeqNo > head.Active {
			return zero, api.ErrInvalid
		}
		if q.WantsWorkspace() {
			cp, e := s.Store.ResolveCheckpoint(ctx, o, q.SessionID, q.TargetSeqNo, q.CheckpointID)
			if e != nil {
				return zero, e
			}
			if q.Kind == wire.Fork && cp.TargetKind != "CLOUD_COMPUTER" || cp.TargetKind == "CLIENT_EDGE" && cp.SessionID != q.SessionID {
				return zero, api.ErrForbidden
			}
			if s.AuthorizeWorkspace != nil {
				if e = s.AuthorizeWorkspace(ctx, o, q.SessionID, cp); e != nil {
					return zero, e
				}
			}
		}
		op, err = s.Store.BeginTimeline(ctx, o, q)
		if errors.Is(err, wire.ErrActiveRuns) && q.Kind == wire.Rewind && s.CancelRuns != nil {
			// Cancellation advances each run's lease fence. Begin rechecks the idle
			// session and revision under its row lock, covering a racing admission.
			if e = s.CancelRuns(ctx, o, q); e != nil {
				return zero, e
			}
			op, err = s.Store.BeginTimeline(ctx, o, q)
		}
		if err != nil {
			return zero, err
		}
	}
	return s.Resume(ctx, o, op)
}
func (s Service) Resume(ctx context.Context, o api.Scope, op wire.Operation) (wire.Operation, error) {
	ctx = wire.WithOperation(ctx, op.OperationID)
	for !op.Terminal() {
		if err := ctx.Err(); err != nil {
			return op, err
		}
		to, safety := "", ""
		switch op.Stage {
		case wire.Pending:
			switch {
			case op.Kind == wire.Fork:
				to = wire.Forked
			case !op.WantsWorkspace():
				to = wire.Completed
			case op.Checkpoint == nil:
				return op, api.ErrConflict
			case op.Checkpoint.TargetKind == "CLIENT_EDGE":
				return op, nil
			default:
				head, err := s.Head(ctx, o, op.SessionID)
				if err != nil {
					return op, err
				}
				safety = wire.SafetyID(op.SessionID, op.OperationID)
				cp, err := s.Store.ResolveCheckpoint(ctx, o, op.SessionID, head.Active, safety)
				if errors.Is(err, s.NotFound) {
					r, e := s.Snapshot(ctx, o, hands.SnapshotRequest{Action: "capture", SessionID: op.SessionID, OperationID: safety})
					if e != nil {
						return op, e
					}
					cp = checkpoint(op.SessionID, safety, "PRE_REWIND_SAFETY", head.Active, *op.Checkpoint, r)
					err = s.Store.SaveCheckpoint(ctx, o, cp)
				}
				if err != nil {
					return op, err
				}
				to = wire.SafetySaved
			}
		case wire.Forked:
			if op.ForkWorkspace {
				if op.Checkpoint == nil || op.Checkpoint.TargetKind != "CLOUD_COMPUTER" {
					return op, api.ErrForbidden
				}
				req, e := s.cloudMutation(ctx, o, op)
				if e != nil {
					return op, e
				}
				result, e := s.Snapshot(ctx, o, req)
				if e != nil {
					return op, e
				}
				if result.Digest != req.TargetDigest {
					return op, api.ErrConflict
				}
				cp := checkpoint(op.ChildSessionID, req.OperationID, "STEP", op.TargetSeqNo, *op.Checkpoint, result)
				if err := s.Store.SaveCheckpoint(ctx, o, cp); err != nil {
					return op, err
				}
			}
			to = wire.Completed
		case wire.SafetySaved:
			if op.Checkpoint == nil {
				return op, api.ErrConflict
			}
			if op.Checkpoint.TargetKind == "CLIENT_EDGE" {
				return op, nil
			}
			req, e := s.cloudMutation(ctx, o, op)
			if e != nil {
				return op, e
			}
			if _, e = s.Snapshot(ctx, o, req); e != nil {
				return op, e
			}
			to = wire.Restored
		case wire.Restored:
			to = wire.Completed
		default:
			return op, api.ErrConflict
		}
		next, err := s.Store.AdvanceTimeline(ctx, o, op.SessionID, op.OperationID, op.Stage, to, safety)
		if err != nil {
			if !errors.Is(err, api.ErrConflict) {
				return op, err
			}
			now, e := s.Store.TimelineOperation(ctx, o, op.SessionID, op.OperationID)
			if e != nil || now.Stage == op.Stage {
				return op, err
			}
			next = now
		}
		op = next
	}
	return op, nil
}

// A host seal must address exactly the original mutation. Derive the
// restore/clone and its fence from the same frozen operation record.
func (s Service) cloudMutation(ctx context.Context, o api.Scope, op wire.Operation) (hands.SnapshotRequest, error) {
	var req hands.SnapshotRequest
	if op.Checkpoint == nil || op.Checkpoint.TargetKind != "CLOUD_COMPUTER" {
		return req, api.ErrForbidden
	}
	switch op.Stage {
	case wire.Forked:
		return hands.SnapshotRequest{Action: "clone", OperationID: wire.SafetyID(op.ChildSessionID, op.OperationID), SessionID: op.ChildSessionID, SourceSessionID: op.Checkpoint.SessionID, TargetDigest: op.Checkpoint.ManifestDigest}, nil
	case wire.SafetySaved:
		head, err := s.Head(ctx, o, op.SessionID)
		if err != nil {
			return req, err
		}
		cp, err := s.Store.ResolveCheckpoint(ctx, o, op.SessionID, head.Active, op.SafetyCheckpointID)
		if err != nil {
			return req, err
		}
		req = hands.SnapshotRequest{Action: "restore", OperationID: wire.ChildID(op.SessionID, op.OperationID), SessionID: op.SessionID, TargetDigest: op.Checkpoint.ManifestDigest, SafetyDigest: cp.ManifestDigest}
		if op.Checkpoint.SessionID != op.SessionID {
			req.SourceSessionID = op.Checkpoint.SessionID
		}
		return req, nil
	default:
		return req, api.ErrConflict
	}
}

// AbandonCloud resolves the uncertainty at the carrier before releasing the
// database writer fence. A completed mutation wins over a racing cancellation.
func (s Service) AbandonCloud(ctx context.Context, o api.Scope, op wire.Operation) (wire.Operation, error) {
	if op.Terminal() {
		return op, nil
	}
	ctx = wire.WithOperation(ctx, op.OperationID)
	req, err := s.cloudMutation(ctx, o, op)
	if err != nil {
		return op, err
	}
	original := req.Action
	req.AbandonAction = original
	req.Action = "abandon"
	result, err := s.Snapshot(ctx, o, req)
	if err == nil {
		switch result.FenceOutcome {
		case hands.SnapshotAbandoned:
			var v wire.Operation
			v, err = s.Store.AdvanceTimeline(ctx, o, op.SessionID, op.OperationID, op.Stage, wire.Aborted, "")
			if err == nil {
				return v, nil
			}
		case hands.SnapshotApplied:
			if result.Digest != req.TargetDigest {
				return op, api.ErrConflict
			}
			// The immutable receipt proves the workspace side effect has finished.
			// Never require a second grant for re-executing that side effect.
			if original == "clone" {
				cp := checkpoint(op.ChildSessionID, req.OperationID, "STEP", op.TargetSeqNo, *op.Checkpoint, result)
				err = s.Store.SaveCheckpoint(ctx, o, cp)
				if err == nil {
					var v wire.Operation
					v, err = s.Store.AdvanceTimeline(ctx, o, op.SessionID, op.OperationID, wire.Forked, wire.Completed, "")
					if err == nil {
						return v, nil
					}
				}
			} else {
				var v wire.Operation
				v, err = s.Store.AdvanceTimeline(ctx, o, op.SessionID, op.OperationID, wire.SafetySaved, wire.Restored, "")
				if err == nil {
					return s.Resume(ctx, o, v)
				}
			}
		default:
			return op, api.ErrConflict
		}
	}
	// A concurrent abort may already have archived the incomplete child.
	// Recover the durable decision even if this caller's target check then failed.
	latest, e := s.Store.TimelineOperation(ctx, o, op.SessionID, op.OperationID)
	if e == nil && latest.Terminal() {
		return latest, nil
	}
	if e == nil && latest.Stage == wire.Restored {
		return s.Resume(ctx, o, latest)
	}
	return op, err
}
func checkpoint(sid, id, kind string, seq uint64, source wire.Checkpoint, r hands.SnapshotResult) wire.Checkpoint {
	return wire.Checkpoint{ID: id, SessionID: sid, Kind: kind, SeqNo: seq, TargetKind: source.TargetKind, TargetID: source.TargetID, ManifestDigest: r.Digest, FilesChangedCount: len(r.AddedPaths) + len(r.ModifiedPaths) + len(r.DeletedPaths), LinesAdded: r.LinesAdded, LinesDeleted: r.LinesDeleted, AddedPaths: r.AddedPaths, ModifiedPaths: r.ModifiedPaths, DeletedPaths: r.DeletedPaths, Warnings: r.Warnings}
}
