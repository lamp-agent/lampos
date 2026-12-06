package lifecycle

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/scheduler"
)

type evictionNodes struct {
	Nodes
	destroy func(context.Context, drivers.Spec) error
}

func (n evictionNodes) Destroy(ctx context.Context, spec drivers.Spec) error {
	return n.destroy(ctx, spec)
}

type evictionAllocator struct {
	scheduler.Allocator
	release func(context.Context, api.Scope, string, string) error
}

func (a evictionAllocator) Release(ctx context.Context, o api.Scope, id, op string) error {
	return a.release(ctx, o, id, op)
}

func TestEvictionPublishesColdAfterDestroyAndRelease(t *testing.T) {
	repo := NewMemory()
	testEvictionPublication(t, repo, repo)
}

func TestPostgresReplicasJournalEvictionBeforeDestroy(t *testing.T) {
	writer, observer := postgresReplicas(t)
	testEvictionPublication(t, writer, observer)
}

func testEvictionPublication(t *testing.T, writer, observer Repository) {
	t.Helper()
	ctx := t.Context()
	m, fleet, nodes, now := testController(t, writer)
	original, err := m.Wake(ctx, testOwner)
	if err != nil {
		t.Fatal(err)
	}
	nodes.files[original.InstanceID()] = "survives"
	reader := observer
	pending := func() Record {
		t.Helper()
		r, err := reader.Read(ctx, testOwner)
		if err != nil || r.Tier != Warm || r.Phase != evicting || r.Snapshot == nil || r.Current.NodeID != "" {
			t.Fatal("published premature COLD", r, err)
		}
		return r
	}
	destroyFails, releaseFails := true, true
	m.cfg.Nodes = evictionNodes{nodes, func(ctx context.Context, spec drivers.Spec) error {
		pending()
		if destroyFails {
			return io.ErrUnexpectedEOF
		}
		return nodes.Destroy(ctx, spec)
	}}
	m.cfg.Allocator = evictionAllocator{fleet, func(ctx context.Context, o api.Scope, id, op string) error {
		pending()
		if releaseFails {
			return io.ErrUnexpectedEOF
		}
		return fleet.Release(ctx, o, id, op)
	}}
	if err := m.Evict(ctx, testOwner); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	r := pending()
	if len(r.Retired) != 1 || nodes.files[original.InstanceID()] != "survives" {
		t.Fatal("lost destruction intent", r)
	}
	// Simulate a Phase 7 row written after backup and before verification of
	// the carrier deletion. Both upgraded readers and writers recover it.
	if err := writer.WithSandbox(ctx, testOwner, TryExclusive, func(ctx context.Context, s Session) error {
		r.Tier, r.Phase = Cold, ""
		return s.Save(ctx, r)
	}); err != nil {
		t.Fatal(err)
	}
	pending()
	rescue := *m
	rescue.cfg.Repository = observer
	reader = writer // Status never shares the single pinned transition connection.
	destroyFails = false
	if _, err := rescue.Wake(ctx, testOwner); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("woke before capacity release", err)
	}
	if r := pending(); len(r.Retired) != 0 || len(r.Releases) != 1 || nodes.launches != 1 {
		t.Fatal("lost release intent", r)
	}
	releaseFails = false
	*now = now.Add(time.Minute)
	if err := rescue.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	cold, err := m.Get(ctx, testOwner)
	if err != nil || cold.Tier != Cold || cold.Phase != "" || len(cold.Releases) != 0 {
		t.Fatal(cold, err)
	}
	for _, n := range mustFleet(t, fleet) {
		if n.Reservations != 0 {
			t.Fatal("COLD retained capacity", n)
		}
	}
	fresh, err := rescue.Wake(ctx, testOwner)
	if err != nil || fresh.Generation <= original.Generation || nodes.files[fresh.InstanceID()] != "survives" {
		t.Fatal("failed archive restore", fresh, err)
	}
}
