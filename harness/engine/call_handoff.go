package engine

import (
	"context"
	"encoding/json"
	"reflect"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// Older workers reject unfamiliar context modes before model or tool dispatch.
const callTaskMode = "CALL_HANDOFF_V1"

// A confirmation never authorizes a send, a write, a script or a delegation.
// An optional read uses the already paired and mounted device. The target
// file is also checked in edgeRequest after any tool argument edits.
func callTaskOverrides(h api.CallHandoff) RunOverrides {
	off := false
	o := RunOverrides{CodeModeEnabled: &off, ToolNames: []string{}, SkillNames: []string{}}
	if f := h.EdgeRead; f != nil {
		one := int64(1)
		o.MaxRunToolCalls = &one
		o.ToolNames = []string{"edge_read_file"}
		o.TargetEdgeDeviceID, o.TargetMountID = f.DeviceID, f.MountID
	} else {
		o.ComputerAccess = &off
	}
	return o
}

// CheckCallTask validates an owner preview without submitting work. SubmitRun
// independently resolves the policy and captures the current mount again.
func (h *DynamicHarness) CheckCallTask(ctx context.Context, s harness.Session, review api.CallHandoff) error {
	o := callTaskOverrides(review)
	p, err := h.ResolveExecutionSpec(ctx, s, o)
	if err != nil {
		return err
	}
	workspace, err := h.admitEdgeWorkspace(ctx, s, p, o)
	if err != nil {
		return err
	}
	return checkCallGrant(review, s, p, workspace)
}

func checkCallGrant(review api.CallHandoff, s harness.Session, p HarnessProfile, workspace *edgeRunTarget) error {
	if review.SessionID != s.ID || review.AgentID != s.AgentID || review.AgentID != p.AgentID ||
		review.AgentVersion != p.AgentVersion || review.TargetLineage != s.LineageRevision || s.ActiveHeadSeqNo != nil ||
		s.AppID != "" || s.ParentSessionID != "" || len(p.SkillNames) != 0 || p.CodeModeEnabled {
		return api.ErrForbidden
	}
	if f := review.EdgeRead; f != nil {
		if workspace == nil || workspace.DeviceID != f.DeviceID || workspace.MountID != f.MountID || !workspace.Capabilities.Read ||
			!p.grants("edge_read_file") || len(p.ToolNames) != 1 || p.QuotaLimits.MaxRunToolCalls != 1 {
			return api.ErrForbidden
		}
	} else if workspace != nil || p.ComputerAccess || len(p.ToolNames) != 0 {
		return api.ErrForbidden
	}
	return nil
}

// Admission checked the exact immutable source event. A revision change can
// remove it even if the physical row still exists. Stop a queued turn or a
// resumed tool proposal rather than following a different active branch.
func (s *runStep) checkCallHandoff(ctx context.Context, p HarnessProfile, o RunOverrides) error {
	h := s.in.CallHandoff
	if h == nil || s.in.ContextMode != callTaskMode || s.run.ID != contracts.CallTaskRunID(s.run.Owner, h.CallTask) ||
		s.run.Origin != store.OriginUserTurn || s.in.UntrustedInterop || s.in.InboxApproval != nil || s.in.AnalysisOnly || s.delegatedInput() ||
		!reflect.DeepEqual(o, callTaskOverrides(*h)) {
		return api.ErrForbidden
	}
	if err := checkCallGrant(*h, s.session, p, s.in.EdgeWorkspace); err != nil {
		return err
	}
	source, err := s.h.cfg.Store.Get(ctx, s.run.Owner, h.SourceSessionID)
	if err != nil {
		return err
	}
	if source.Owner != s.run.Owner || source.DotID != s.run.DotID || source.Kind != harness.Primary || source.ID != h.SourceSessionID ||
		source.LineageRevision != h.SourceLineage || source.ActiveHead() < h.SourceSeq || source.AgentID != h.SourceAgentID {
		return api.ErrForbidden
	}
	return nil
}

// CallTaskResult locates the one final assistant event from the committed
// checkpoint. The caller must check that row against the active history.
func CallTaskResult(r store.Run) (string, uint64, error) {
	var c struct{ WindowSeqs []uint64 }
	if r.Status != store.RunCompleted || r.CheckpointStep < 1 || json.Unmarshal(r.Checkpoint, &c) != nil ||
		len(c.WindowSeqs) == 0 || c.WindowSeqs[len(c.WindowSeqs)-1] == 0 {
		return "", 0, api.ErrConflict
	}
	return harness.RunEventID(r.ID, r.CheckpointStep, 0), c.WindowSeqs[len(c.WindowSeqs)-1], nil
}
