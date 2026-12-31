package engine

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

var errSnapshotUnavailable = errors.New("workspace capture unavailable")

func (s *runStep) mutatesWorkspace(c providers.ToolCall) bool {
	if !s.profile.ComputerAccess || s.profile.SandboxPolicy != api.AgentSandboxPersonal || !s.profile.grants(c.Name) {
		return false
	}
	switch c.Name {
	case "computer_exec", "computer_install", "computer_desktop_action":
		return true
	case "run_skill_script":
		var args struct {
			Skill string `json:"skill"`
		}
		if json.Unmarshal([]byte(c.Arguments), &args) != nil {
			return false
		}
		lane, _ := s.profile.SkillBundle(args.Skill)
		return lane == hands.PersonalLane
	}
	return false
}

// A single model-visible tool receipt owns one before/after boundary. All
// file-mutating inner JS calls share that boundary, including across VM replay.
func (s *runStep) beforeWorkspaceMutation(ctx context.Context, c providers.ToolCall) error {
	if s.h.cfg.CaptureWorkspace == nil || s.c.WorkspaceBefore != "" || s.run.Origin == store.OriginMemoryWeave || !s.mutatesWorkspace(c) {
		return nil
	}
	cp, err := s.captureWorkspace(ctx, "before", "")
	if err != nil {
		return err
	}
	s.c.WorkspaceBefore = cp.ManifestDigest
	s.c.RemoteFailures = 0
	return s.commit(ctx, store.RunStep{Status: store.RunRunning, WorkspaceCheckpoint: cp}, nil)
}

func (s *runStep) captureWorkspace(ctx context.Context, phase, previous string) (*rewind.Checkpoint, error) {
	if s.h.cfg.CaptureWorkspace == nil || s.c.ToolIntent == nil || s.session.Owner != s.run.Owner || s.session.ID != s.run.SessionID || s.c.ModelStep < 1 {
		return nil, errInvalidCheckpoint
	}
	if err := s.h.checkAgentRevision(ctx, s.session, s.profile); err != nil {
		return nil, err
	}
	if err := s.h.cfg.Durable.CheckRunLease(ctx, s.run); err != nil {
		return nil, err
	}
	op := dispatchID("workspace-checkpoint", s.run.ID, s.c.ToolIntent.Key, phase)
	q := hands.SnapshotRequest{Action: "capture", OperationID: op, SessionID: s.session.ID, AgentID: s.profile.AgentID, AgentVersion: s.profile.AgentVersion, PreviousDigest: previous}
	snapshot, err := s.h.cfg.CaptureWorkspace(harness.WithToolSession(ctx, s.session), s.run.Owner, q)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) || errors.Is(err, store.ErrStaleLeaseFence) {
			return nil, err
		}
		// A busy guest can report Conflict while another session has a live
		// filesystem writer. No job has been started by the capture call.
		return nil, errSnapshotUnavailable
	}
	cp := &rewind.Checkpoint{ID: op, Kind: "STEP", SessionID: s.session.ID, RunID: s.run.ID, StepNo: uint64(s.c.ModelStep), TargetKind: "CLOUD_COMPUTER", TargetID: hands.OwnerKey(s.run.Owner), ManifestDigest: snapshot.Digest, Warnings: snapshot.Warnings}
	if phase == "after" {
		cp.AddedPaths, cp.ModifiedPaths, cp.DeletedPaths = snapshot.AddedPaths, snapshot.ModifiedPaths, snapshot.DeletedPaths
		cp.FilesChangedCount = len(snapshot.AddedPaths) + len(snapshot.ModifiedPaths) + len(snapshot.DeletedPaths)
		cp.LinesAdded, cp.LinesDeleted = snapshot.LinesAdded, snapshot.LinesDeleted
	}

	return cp, nil
}
