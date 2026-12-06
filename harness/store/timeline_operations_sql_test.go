package store

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
)

type durableTimeline interface {
	forkHistoryRepository
	rewind.TimelineStore
}

func TestSQLTimelineOperationRecovery(t *testing.T) {
	db, peer := postgresTestPool(t), postgresTestPool(t)
	a, b := NewPostgres(db), NewPostgres(peer)
	ctx := t.Context()
	o := api.Scope{TenantID: "rewind-" + newID(), UserID: "person"}
	dot, s, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	write := func(id string, head uint64) error {
		_, err := b.AppendEvent(ctx, harness.SessionEvent{ID: newID(), DotID: dot.ID, SessionID: id, Owner: o, Role: api.User, Modality: api.Text, Text: "timeline"}, head)
		return err
	}
	if err = write(s.ID, 0); err != nil {
		t.Fatal(err)
	}
	cp := rewind.Checkpoint{ID: newID(), Kind: "STEP", TargetKind: "CLOUD_COMPUTER", TargetID: "fixture-workspace", ManifestDigest: strings.Repeat("a", 64), SessionID: s.ID, SeqNo: 1}
	if err = a.SaveCheckpoint(ctx, o, cp); err != nil {
		t.Fatal(err)
	}
	if err = b.SaveCheckpoint(ctx, o, cp); err != nil {
		t.Fatalf("idempotent capture: %v", err)
	}
	if err = write(s.ID, 1); err != nil {
		t.Fatal(err)
	}
	id := newID()
	req := rewind.Request{SessionID: s.ID, OperationID: id, Mode: rewind.Both, Kind: rewind.Rewind, TargetSeqNo: 1}
	op, err := a.BeginTimeline(ctx, o, req)
	if err != nil || op.Stage != rewind.Pending || op.Checkpoint == nil || op.Checkpoint.ID != cp.ID {
		t.Fatalf("reserve %+v %v", op, err)
	}
	if err = write(s.ID, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("write escaped restore fence: %v", err)
	}
	copyReq := req
	copyReq.TargetSeqNo = 0
	if _, err = b.BeginTimeline(ctx, o, copyReq); !errors.Is(err, api.ErrConflict) {
		t.Fatal("same key was reused", err)
	}
	if _, err = b.AdvanceTimeline(ctx, o, s.ID, id, rewind.Pending, rewind.Completed, ""); !errors.Is(err, api.ErrConflict) {
		t.Fatal("skipped safety", err)
	}
	safety := cp
	safety.ID = rewind.SafetyID(s.ID, id)
	safety.Kind = "PRE_REWIND_SAFETY"
	safety.SeqNo = 2
	if err = b.SaveCheckpoint(rewind.WithOperation(ctx, id), o, safety); err != nil {
		t.Fatal(err)
	}
	for _, p := range [][3]string{{rewind.Pending, rewind.SafetySaved, safety.ID}, {rewind.SafetySaved, rewind.Restored, safety.ID}, {rewind.Restored, rewind.Completed, safety.ID}} {
		if _, err = b.AdvanceTimeline(ctx, o, s.ID, id, p[0], p[1], p[2]); err != nil {
			t.Fatal(err)
		}
	}
	done, err := a.BeginTimeline(ctx, o, req)
	if err != nil || done.Stage != rewind.Completed {
		t.Fatalf("lost reply %+v %v", done, err)
	}
	got, err := a.Get(ctx, o, s.ID)
	if err != nil || got.ActiveHead() != 1 || got.LastSeq != 2 {
		t.Fatal(got, err)
	}
	if c, err := a.ResolveCheckpoint(ctx, o, s.ID, 2, safety.ID); err != nil || c.Kind != "PRE_REWIND_SAFETY" {
		t.Fatal("lost safety", c, err)
	}
	foreign := api.Scope{TenantID: o.TenantID + "x", UserID: o.UserID}
	if _, err := a.TimelineOperation(ctx, foreign, s.ID, id); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign lookup", err)
	}
	id = newID()
	child := rewind.ChildID(s.ID, id)
	other, err := b.ForkSession(ctx, o, s.ID, newID(), 1)
	if err != nil {
		t.Fatal(err)
	}
	req = rewind.Request{SessionID: s.ID, OperationID: id, Kind: rewind.Fork, TargetSeqNo: 1, ChildSessionID: child, ForkWorkspace: true}
	if _, err = a.BeginTimeline(ctx, o, req); err != nil {
		t.Fatal(err)
	}
	if _, err = b.ForkSession(ctx, o, other.ID, child, 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("another source claimed the reserved fork destination", err)
	}
	if _, err = a.AdvanceTimeline(ctx, o, s.ID, id, rewind.Pending, rewind.Forked, ""); err != nil {
		t.Fatal(err)
	}
	if err = write(child, 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("child accepted writes before clone", err)
	}
	for _, id := range []string{s.ID, child, other.ID} {
		if err = b.CheckComputerControl(ctx, o, id); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("shared computer session %s bypassed pending clone: %v", id, err)
		}
	}
	if err := b.CheckComputerControl(ctx, foreign, child); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign caller learned a pending child's state: %v", err)
	}
	clone := cp
	clone.ID = rewind.SafetyID(child, id)
	clone.SessionID = child
	if _, err = b.AdvanceTimeline(ctx, o, s.ID, id, rewind.Forked, rewind.Completed, ""); !errors.Is(err, api.ErrConflict) {
		t.Fatal("uncloned workspace marked complete", err)
	}
	if err = a.SaveCheckpoint(rewind.WithOperation(ctx, id), o, clone); err != nil {
		t.Fatal("clone receipt", err)
	}
	if _, err = b.AdvanceTimeline(ctx, o, s.ID, id, rewind.Forked, rewind.Completed, ""); err != nil {
		t.Fatal(err)
	}
	if err = write(child, 1); err != nil {
		t.Fatal(err)
	}
	if err := a.CheckComputerControl(ctx, o, other.ID); err != nil {
		t.Fatal("shared computer remained blocked after cloning", err)
	}
	if c, err := b.ResolveCheckpoint(ctx, o, child, 1, cp.ID); err != nil || c.SessionID != s.ID {
		t.Fatal("frozen inherited checkpoint", c, err)
	}
	baseline := cp
	baseline.ID = newID()
	baseline.SessionID = child
	if err = b.SaveCheckpoint(ctx, o, baseline); err != nil {
		t.Fatal(err)
	}
	if c, err := a.ResolveCheckpoint(ctx, o, child, 1, ""); err != nil || c.ID != baseline.ID {
		t.Fatal("own snapshot on inherited row", c, err)
	}
	grandchild, err := a.ForkSession(ctx, o, child, newID(), 1)
	if err != nil {
		t.Fatal(err)
	}
	later := baseline
	later.ID = newID()
	if err = b.SaveCheckpoint(ctx, o, later); err != nil {
		t.Fatal(err)
	}
	if c, err := a.ResolveCheckpoint(ctx, o, grandchild.ID, 1, baseline.ID); err != nil || c.ID != baseline.ID {
		t.Fatal("inherited snapshot on inherited row", c, err)
	}
	if _, err := a.ResolveCheckpoint(ctx, o, grandchild.ID, 1, later.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("checkpoint switched after ancestor added another at the same sequence", err)
	}
	exerciseAbortedClone(t, a, b, db, s, cp.ID)
}

func exerciseAbortedClone(t *testing.T, a, b durableTimeline, db *sql.DB, source harness.Session, checkpointID string) {
	t.Helper()
	ctx := t.Context()
	o := source.Owner
	id := newID()
	child := rewind.ChildID(source.ID, id)
	req := rewind.Request{SessionID: source.ID, OperationID: id, ChildSessionID: child, Kind: rewind.Fork, ForkWorkspace: true, TargetSeqNo: 1, CheckpointID: checkpointID}
	if _, err := a.BeginTimeline(ctx, o, req); err != nil {
		t.Fatal(err)
	}
	if _, err := b.AdvanceTimeline(ctx, o, source.ID, id, rewind.Pending, rewind.Forked, ""); err != nil {
		t.Fatal(err)
	}
	device, mount := newID(), newID()
	var key [32]byte
	rand.Read(key[:])
	if _, err := db.ExecContext(ctx, "INSERT INTO edge_devices(id,user_id,tenant_subject,device_name,os_arch,ed25519_public_key) SELECT $1,user_id,$2,'fixture','linux',$3 FROM dots WHERE id=$4", device, o.TenantID, key[:], source.DotID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO edge_workspace_mounts(id,device_id,user_id,alias,root_path_display,exec_policy) SELECT $1,id,user_id,'work','work','READ_ONLY' FROM edge_devices WHERE id=$2", mount, device); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE sessions SET target_edge_device_id=$1,target_mount_id=$2 WHERE id=$3", device, mount, child); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	for _, repo := range []durableTimeline{a, b} {
		go func() {
			_, err := repo.AdvanceTimeline(ctx, o, source.ID, id, rewind.Forked, rewind.Aborted, "")
			done <- err
		}()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Get(ctx, o, child); !errors.Is(err, ErrNotFound) {
		t.Fatal("aborted child remains active", err)
	}
	archived, err := a.GetArchivedTask(ctx, o, child)
	if err != nil || archived.ForkedFromSessionID != source.ID || archived.ActiveHead() != 1 {
		t.Fatal("missing fork audit metadata", archived, err)
	}
	var unbound bool
	if err := db.QueryRowContext(ctx, "SELECT target_edge_device_id IS NULL AND target_mount_id IS NULL FROM sessions WHERE id=$1", child).Scan(&unbound); err != nil || !unbound {
		t.Fatal("aborted child still owns a binding", err)
	}
	if op, err := a.TimelineOperation(ctx, o, source.ID, id); err != nil || op.Stage != rewind.Aborted {
		t.Fatal("lost terminal receipt", op, err)
	}
	if parent, err := b.Get(ctx, o, source.ID); err != nil || parent.ActiveHead() != 1 || parent.LastSeq != 2 {
		t.Fatal("abort changed parent", parent, err)
	}
}
