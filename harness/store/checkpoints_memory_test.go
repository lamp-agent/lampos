package store

import (
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
)

func TestForkFreezesCheckpointIdentityAndRewindRetainsSafety(t *testing.T) {
	ctx := t.Context()
	db := NewMemory()
	owner := api.Scope{TenantID: "checkpoints", UserID: "reader"}
	_, s, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err = db.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: owner, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: "edit"}, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	receipt := rewind.Checkpoint{ID: newID(), SessionID: s.ID, SeqNo: 2, Kind: "STEP", TargetKind: "CLOUD_COMPUTER", TargetID: "computer", ManifestDigest: strings.Repeat("a", 64), AddedPaths: []string{"notes.txt"}, FilesChangedCount: 1}
	if err = db.SaveCheckpoint(ctx, owner, receipt); err != nil {
		t.Fatal(err)
	}
	child, err := db.ForkSession(ctx, owner, s.ID, newID(), 2)
	if err != nil {
		t.Fatal(err)
	}
	next := receipt
	next.ID = newID()
	next.ManifestDigest = strings.Repeat("b", 64)
	if err = db.SaveCheckpoint(ctx, owner, next); err != nil {
		t.Fatal(err)
	}
	got, err := db.ResolveCheckpoint(ctx, owner, child.ID, 2, "")
	if err != nil || got.ID != receipt.ID {
		t.Fatal("fork followed later snapshot", got, err)
	}
	materialized := receipt
	materialized.ID, materialized.SessionID = newID(), child.ID
	if err = db.SaveCheckpoint(ctx, owner, materialized); err != nil {
		t.Fatal(err)
	}
	grand, err := db.ForkSession(ctx, owner, child.ID, newID(), 2)
	if err != nil {
		t.Fatal(err)
	}
	nested, err := db.ResolveCheckpoint(ctx, owner, grand.ID, 2, "")
	if err != nil || nested.ID != materialized.ID {
		t.Fatal("lost intermediary fork's checkpoint at inherited sequence", nested, err)
	}
	got.AddedPaths[0] = "tampered"
	orig, err := db.ResolveCheckpoint(ctx, owner, s.ID, 2, receipt.ID)
	if err != nil || orig.AddedPaths[0] != "notes.txt" {
		t.Fatal("mutable receipt", orig, err)
	}
	safety := next
	safety.ID = newID()
	safety.Kind = "PRE_REWIND_SAFETY"
	if err = db.SaveCheckpoint(ctx, owner, safety); err != nil {
		t.Fatal(err)
	}
	if _, err = db.RewindSession(ctx, owner, s.ID, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ResolveCheckpoint(ctx, owner, s.ID, 2, receipt.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("inactive ordinary checkpoint visible", err)
	}
	got, err = db.ResolveCheckpoint(ctx, owner, s.ID, 2, safety.ID)
	if err != nil || got.ID != safety.ID {
		t.Fatal("lost recovery safety point", err)
	}
	all, err := db.Checkpoints(ctx, owner, s.ID, 0, 10)
	if err != nil || len(all) != 1 || all[0].ID != safety.ID {
		t.Fatal(all, err)
	}
}
