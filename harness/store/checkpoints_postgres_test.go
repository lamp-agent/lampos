package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	timeline "github.com/lamp-agent/lampos/harness/rewind"
)

func TestPostgresWorkspaceCheckpointAndToolReceiptShareLeaseAndTransaction(t *testing.T) {
	ctx := t.Context()
	a, b := isolatedDispatchPools(t)
	owner := api.Scope{TenantID: "workspace-db", UserID: newID()}
	_, s, err := a.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Input: []byte(`{"Text":"edit"}`)})
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.ClaimRun(ctx, "first", time.Minute)
	if err != nil || first == nil {
		t.Fatal("missing first claim", err)
	}
	before := rewind.Checkpoint{ID: newID(), SessionID: s.ID, SeqNo: 0, RunID: r.ID, StepNo: 1, Kind: "STEP", TargetKind: "CLOUD_COMPUTER", TargetID: "pc", ManifestDigest: strings.Repeat("a", 64)}
	step := RunStep{Status: RunRunning, WorkspaceCheckpoint: &before}
	granted, err := a.CommitRunStep(ctx, *first, step)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseRunLease(ctx, granted); err != nil {
		t.Fatal(err)
	}
	second, err := b.ClaimRun(ctx, "rescuer", time.Minute)
	if err != nil || second == nil {
		t.Fatal(err)
	}
	after := before
	after.ID = newID()
	after.SeqNo = 1
	after.ManifestDigest = strings.Repeat("b", 64)
	after.AddedPaths = []string{"first.go"}
	after.FilesChangedCount = 1
	step.WorkspaceCheckpoint = &after
	step.Events = []harness.SessionEvent{{ID: newID(), Role: api.Tool, Modality: api.ToolUse, Tool: []byte(`{"ok":true}`)}}
	if _, err = a.CommitRunStep(ctx, granted, step); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("stale claim committed", err)
	}
	after.ManifestDigest = "invalid"
	if _, err = b.CommitRunStep(ctx, *second, step); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("bad checkpoint committed", err)
	}
	observed, err := b.Get(ctx, owner, s.ID)
	if err != nil || observed.LastSeq != 0 {
		t.Fatal("partial canonical write", observed.LastSeq, err)
	}
	after.ManifestDigest = strings.Repeat("b", 64)
	if _, err = b.CommitRunStep(ctx, *second, step); err != nil {
		t.Fatal(err)
	}
	resolved, err := b.ResolveCheckpoint(ctx, owner, s.ID, 1, after.ID)
	if err != nil || resolved.ManifestDigest != after.ManifestDigest || len(resolved.AddedPaths) != 1 {
		t.Fatal("checkpoint recovery", resolved, err)
	}
	if _, err = a.ResolveCheckpoint(ctx, api.Scope{TenantID: "another", UserID: owner.UserID}, s.ID, 1, after.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-tenant recovery", err)
	}
	files := after.ManifestDigest
	restore := timeline.Service{Store: b, NotFound: ErrNotFound,
		Head: func(ctx context.Context, o api.Scope, id string) (timeline.Head, error) {
			v, e := a.Get(ctx, o, id)
			return timeline.Head{Active: v.ActiveHead(), Last: v.LastSeq, Revision: v.LineageRevision}, e
		},
		CancelRuns: func(ctx context.Context, o api.Scope, request rewind.Request) error {
			_, e := a.CancelRun(ctx, o, r.ID)
			return e
		},
		Snapshot: func(_ context.Context, o api.Scope, q hands.SnapshotRequest) (hands.SnapshotResult, error) {
			if o != owner || q.SessionID != s.ID {
				t.Fatal("workspace authority escaped")
			}
			switch q.Action {
			case "capture":
				return hands.SnapshotResult{Digest: files}, nil
			case "restore":
				if q.SafetyDigest != after.ManifestDigest || q.TargetDigest != before.ManifestDigest {
					t.Fatal("invalid safety/target", q)
				}
				files = q.TargetDigest
				return hands.SnapshotResult{Digest: files}, nil
			default:
				t.Fatal("unexpected workspace action", q.Action)
				return hands.SnapshotResult{}, api.ErrInvalid
			}
		}}
	req := rewind.Request{OperationID: "rewind-tool-step", SessionID: s.ID, Kind: rewind.Rewind, Mode: rewind.Both, TargetSeqNo: 0, CheckpointID: before.ID}
	finished, err := restore.Execute(ctx, owner, req)
	if err != nil || finished.Stage != rewind.Completed || files != before.ManifestDigest {
		t.Fatal("rewind", finished, err)
	}
	head, err := a.Get(ctx, owner, s.ID)
	if err != nil || head.ActiveHead() != 0 || head.LastSeq != 1 {
		t.Fatal("rewind changed audit history", head, err)
	}
	safe, err := a.ResolveCheckpoint(ctx, owner, s.ID, 1, finished.SafetyCheckpointID)
	if err != nil || safe.ManifestDigest != after.ManifestDigest {
		t.Fatal("workspace safety inaccessible after rewind", safe, err)
	}
}
