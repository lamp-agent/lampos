package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func (s *service) verifiedSnapshot(ctx context.Context, p edge.SnapshotProof) (time.Time, error) {
	if err := traffic.RequireLive(ctx, p.Statement.Owner.TenantID, p.Statement.Owner.UserID); err != nil {
		return time.Time{}, err
	}
	if s.edgeRegistry == nil {
		return time.Time{}, api.ErrForbidden
	}
	id, err := s.edgeRegistry.DeviceIdentity(ctx, p.Statement.DeviceID)
	if err != nil {
		return time.Time{}, err
	}
	anchor := time.Now()
	now := s.config.Edge.proofTime()
	if id.Owner != p.Statement.Owner || !p.Verify(id.PublicKey, now) {
		return time.Time{}, api.ErrForbidden
	}
	deadline := anchor.Add(p.Statement.ExpiresAt.Sub(now))
	t, err := s.edgeRegistry.Binding(ctx, id.Owner, p.Statement.SessionID)
	if err != nil {
		return time.Time{}, err
	}
	if t.DeviceID != p.Statement.DeviceID || t.MountID != p.Statement.MountID {
		return time.Time{}, api.ErrForbidden
	}
	return deadline, nil
}

func (s *service) localEdgeSnapshotHTTP(w http.ResponseWriter, r *http.Request) {
	var p edge.SnapshotProof
	if !readEdgeJSON(w, r, &p) {
		return
	}
	ctx := r.Context()
	deadline, err := s.verifiedSnapshot(ctx, p)
	if err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := s.edgeAccess.consume(ctx, p.Statement.DeviceID, p.Statement.Nonce); err != nil {
		fail(w, err)
		return
	}
	var out edge.SnapshotReply
	if s.roles.Harness {
		out, err = s.applyLocalSnapshot(ctx, p)
	} else if s.brain != nil {
		var body io.ReadCloser
		body, err = s.brain.post(ctx, "EdgeSnapshot", p)
		if err == nil {
			defer body.Close()
			err = json.NewDecoder(io.LimitReader(body, 64<<10)).Decode(&out)
		}
	} else {
		err = api.ErrForbidden
	}
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *service) localEdgeSnapshotRPC(w http.ResponseWriter, r *http.Request) {
	var p edge.SnapshotProof
	if !readEdgeJSON(w, r, &p) {
		return
	}
	out, err := s.applyLocalSnapshot(r.Context(), p)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *service) authorizeEdgeTimeline(ctx context.Context, o api.Scope, sid, mount string) error {
	return s.authorizeEdgeSnapshot(ctx, o, sid, mount, "")
}

func (s *service) authorizeEdgeSnapshot(ctx context.Context, o api.Scope, sid, mount, action string) error {
	if s.edgeRegistry == nil || s.kernel == nil || s.repo == nil || strings.HasPrefix(o.TenantID, "app.") {
		return api.ErrForbidden
	}
	t, err := s.edgeRegistry.Binding(ctx, o, sid)
	if err != nil {
		return err
	}
	if t.MountID != mount || !edge.ValidBindingID(t.DeviceID) {
		return api.ErrForbidden
	}
	sess, err := s.repo.Get(ctx, o, sid)
	if err != nil {
		return err
	}
	if sess.Owner != o || sess.AppID != "" || sess.ParentSessionID != "" {
		return api.ErrForbidden
	}
	p, err := s.kernel.ResolveExecutionSpec(ctx, sess, engine.RunOverrides{})
	if err != nil {
		return err
	}
	// A local mutation restore uses a device-signed head query to recheck
	// the current binding. It needs no session timeline mutation authority.
	allowMutationRecovery := action == edge.SnapshotHead && (p.GrantsTool("edge_write_file") || p.GrantsTool("edge_delete_file"))
	if p.AgentID != sess.AgentID || p.AgentVersion != sess.AgentVersion || (!p.GrantsTool("edge_read_file") && !p.GrantsTool("edge_list_files") && !allowMutationRecovery) {
		return api.ErrUnauthorizedForAgent
	}
	return nil
}

func (s *service) applyLocalSnapshot(ctx context.Context, proof edge.SnapshotProof) (edge.SnapshotReply, error) {
	var out edge.SnapshotReply
	q := proof.Statement
	deadline, err := s.verifiedSnapshot(ctx, proof)
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := s.authorizeEdgeSnapshot(ctx, q.Owner, q.SessionID, q.MountID, q.Action); err != nil {
		return out, err
	}
	db := s.timelineStore()
	if db == nil {
		return out, api.ErrForbidden
	}
	sess, err := s.repo.Get(ctx, q.Owner, q.SessionID)
	if err != nil {
		return out, err
	}
	out.SeqNo = sess.ActiveHead()
	out.ValidUntil = q.ExpiresAt
	cp := q.Receipt
	if cp != nil && (cp.SessionID != q.SessionID || cp.TargetKind != "CLIENT_EDGE" || cp.TargetID != q.MountID || cp.RunID != "" || cp.StepNo != 0) {
		return out, api.ErrForbidden
	}
	switch q.Action {
	case edge.SnapshotHead:
		if look, ok := db.(interface {
			WorkspaceCheckpoint(context.Context, api.Scope, string, uint64, string, string) (rewind.Checkpoint, error)
		}); ok {
			prior, err := look.WorkspaceCheckpoint(ctx, q.Owner, q.SessionID, out.SeqNo, "CLIENT_EDGE", q.MountID)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return out, err
			}
			if prior.SessionID == q.SessionID {
				out.PreviousDigest = prior.ManifestDigest
			}
		}
		return out, nil
	case edge.SnapshotSave:
		if cp.Kind != "STEP" || cp.ID != edge.MountID(q.SessionID, "snapshot-"+q.OperationID) || s.admission == nil {
			return out, api.ErrForbidden
		}
		err = s.admission.WithSessionWrite(ctx, q.Owner, q.SessionID, func(locked context.Context) error {
			if e := s.authorizeEdgeTimeline(locked, q.Owner, q.SessionID, q.MountID); e != nil {
				return e
			}
			cur, e := s.repo.Get(locked, q.Owner, q.SessionID)
			if e != nil {
				return e
			}
			if cur.ActiveHead() != cp.SeqNo {
				old, e := db.ResolveCheckpoint(locked, q.Owner, q.SessionID, cp.SeqNo, cp.ID)
				if e != nil || old.ManifestDigest != cp.ManifestDigest {
					return api.ErrConflict
				}
			}
			return db.SaveCheckpoint(locked, q.Owner, *cp)
		})
		return out, err
	}
	op, err := db.TimelineOperation(ctx, q.Owner, q.SessionID, q.OperationID)
	if err != nil {
		return out, err
	}
	if op.Kind != rewind.Rewind || (op.Mode != rewind.Both && op.Mode != rewind.WorkspaceOnly) || op.Stage == rewind.Aborted || op.Checkpoint == nil || op.Checkpoint.SessionID != q.SessionID || op.Checkpoint.TargetKind != "CLIENT_EDGE" || op.Checkpoint.TargetID != q.MountID {
		return out, api.ErrForbidden
	}
	if (q.Action == edge.RestoreAuthorize || q.Action == edge.RestoreSafety) && op.Stage != rewind.Completed {
		if err := defcon.CheckWrite(); err != nil {
			return out, err
		}
	}
	out.Target = op.Checkpoint
	out.SafetyID = rewind.SafetyID(q.SessionID, q.OperationID)
	if q.Action == edge.RestoreAuthorize || q.Action == edge.RestoreComplete {
		if op.SafetyCheckpointID != out.SafetyID || q.Approval == nil {
			return out, api.ErrForbidden
		}
		safety, e := db.ResolveCheckpoint(ctx, q.Owner, q.SessionID, q.Approval.SafetySeqNo, op.SafetyCheckpointID)
		if e != nil {
			return out, e
		}
		approval, e := q.RestoreApproval(out.Target, &safety)
		if e != nil || approval != *q.Approval {
			return out, api.ErrForbidden
		}
		out.Safety = &safety
	}

	switch q.Action {
	case edge.RestoreAuthorize:
		out.Complete = op.Stage == rewind.Completed
		if !out.Complete && op.Stage != rewind.SafetySaved && op.Stage != rewind.Restored {
			return out, api.ErrConflict
		}
	case edge.RestorePlan:
		out.Complete = op.Stage == rewind.Completed
		if !out.Complete && op.SafetyCheckpointID != "" {
			safety, e := db.ResolveCheckpoint(ctx, q.Owner, q.SessionID, out.SeqNo, op.SafetyCheckpointID)
			if e != nil {
				return out, e
			}
			out.Safety = &safety
		}
	case edge.RestoreSafety, edge.RestoreComplete:
		stage := rewind.SafetySaved
		if q.Action == edge.RestoreSafety && (cp.Kind != "PRE_REWIND_SAFETY" || cp.ID != out.SafetyID || cp.SeqNo != out.SeqNo) {
			return out, api.ErrForbidden
		}
		if q.Action == edge.RestoreComplete {
			if cp.ID != op.Checkpoint.ID || cp.ManifestDigest != op.Checkpoint.ManifestDigest {
				return out, api.ErrForbidden
			}
			stage = rewind.Restored
		}
		updated, e := s.acceptEdgeTimelineReceipt(ctx, q.Owner, q.SessionID, q.OperationID, q.DeviceID, q.MountID, stage, *cp)
		if e != nil {
			return out, e
		}
		out.Complete = updated.Stage == rewind.Completed
	default:
		return out, api.ErrInvalid
	}
	return out, nil
}
