package lifecycle

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

type resetNodes struct {
	*testNode
	loseAck bool
}

func (n *resetNodes) PurgeArchive(ctx context.Context, o api.Scope, epoch uint64) error {
	spec := drivers.Spec{SandboxID: wire.OwnerKey(o), ArchiveEpoch: epoch}
	if err := n.archive.Purge(ctx, o, spec.ArchiveID()); err != nil {
		return err
	}
	if n.loseAck {
		n.loseAck = false
		return io.ErrUnexpectedEOF
	}
	return nil
}

func TestResetRecoveryErasesSupersededArchivesAndFencesRetries(t *testing.T) {
	repo := NewMemory()
	testResetRecovery(t, repo, repo)
}

func TestPostgresReplicasRecoverFactoryReset(t *testing.T) {
	first, second := postgresReplicas(t)
	testResetRecovery(t, first, second)
}

func testResetRecovery(t *testing.T, repo, rescue Repository) {
	t.Helper()
	ctx := t.Context()
	m, _, base, _ := testController(t, repo)
	nodes := &resetNodes{testNode: base}
	m.cfg.Nodes = nodes
	writeSnapshot := func(o api.Scope, data string) (drivers.Spec, snapshot.Ref) {
		t.Helper()
		spec, err := m.Wake(ctx, o)
		if err != nil {
			t.Fatal(err)
		}
		nodes.files[spec.InstanceID()] = data
		if err := m.Pause(ctx, o); err != nil {
			t.Fatal(err)
		}
		r, err := m.Get(ctx, o)
		if err != nil || r.Snapshot == nil {
			t.Fatal(r, err)
		}
		return spec, *r.Snapshot
	}
	other := api.Scope{TenantID: "other-tenant", UserID: testOwner.UserID}
	otherSpec, otherRef := writeSnapshot(other, "sibling")
	old, first := writeSnapshot(testOwner, "superseded")
	_, last := writeSnapshot(testOwner, "latest")
	if err := m.Evict(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	nodes.loseAck = true
	if err := m.Reset(ctx, testOwner, "op-A"); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if _, err := m.Wake(ctx, testOwner); !errors.Is(err, api.ErrConflict) {
		t.Fatal("woke incomplete reset", err)
	}
	for _, ref := range []snapshot.Ref{first, last} {
		if err := nodes.archive.Verify(ctx, testOwner, old.ArchiveID(), ref); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal("archive survived", err)
		}
	}
	if err := nodes.archive.Verify(ctx, other, otherSpec.ArchiveID(), otherRef); err != nil {
		t.Fatal("another owner lost data", err)
	}
	// A restarted controller discovers and finishes the pending reset.
	next := *m
	next.cfg.Repository = rescue
	if err := next.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	newDisk, err := next.Wake(ctx, testOwner)
	if err != nil || nodes.files[newDisk.InstanceID()] != "" || newDisk.Generation <= old.Generation || newDisk.ArchiveID() == old.ArchiveID() {
		t.Fatal(newDisk, err)
	}
	_, latest := writeSnapshot(testOwner, "latest")
	if err := nodes.PurgeArchive(ctx, testOwner, old.ArchiveEpoch); err != nil {
		t.Fatal(err)
	}
	if err := next.Reset(ctx, testOwner, "op-A"); err != nil {
		t.Fatal(err)
	}
	if err := nodes.archive.Verify(ctx, testOwner, newDisk.ArchiveID(), latest); err != nil {
		t.Fatal("stale retry touched new generation", err)
	}
	if err := next.Reset(ctx, testOwner, "op-B"); err != nil {
		t.Fatal(err)
	}
	third, thirdRef := writeSnapshot(testOwner, "after B")
	if err := next.Reset(ctx, testOwner, "op-A"); err != nil {
		t.Fatal(err)
	}
	if err := nodes.archive.Verify(ctx, testOwner, third.ArchiveID(), thirdRef); err != nil {
		t.Fatal(err)
	}
}
