package scheduler

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestPersonalComputerRegionPinning(t *testing.T) {
	m, err := NewMemory(Config{})
	if err != nil {
		t.Fatal(err)
	}
	assertDataRegion(t, m, Request{DataRegion: "sg", Owner: api.Scope{TenantID: "tenant", UserID: "user"}})
}

func TestPostgresPersonalComputerRegionPinning(t *testing.T) {
	a, b := schedulerPostgresPools(t)
	ctx := t.Context()
	m, err := NewPostgres(a, Config{})
	if err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "tenant", UserID: "user"}
	q := Request{Owner: o, SandboxID: "pc", OperationID: "wake", Resources: Resources{1, 1, 1}}
	if _, err := m.Reserve(ctx, q); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("unknown owner was admitted: %v", err)
	}
	tenant := sha256.Sum256([]byte(o.TenantID))
	if _, err := b.ExecContext(ctx, `INSERT INTO users(tenant_id,subject,tenant_subject,data_region) VALUES($1,$2,$3,'sg')`, tenant[:], o.UserID, []byte(o.TenantID)); err != nil {
		t.Fatal(err)
	}
	q.DataRegion = "ae"
	if _, err := m.Reserve(ctx, q); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("caller overrode owner region: %v", err)
	}
	q.DataRegion = ""
	assertDataRegion(t, m, q)
	if _, err := b.ExecContext(ctx, `UPDATE users SET erasing=true WHERE tenant_id=$1 AND subject=$2`, tenant[:], o.UserID); err != nil {
		t.Fatal(err)
	}
	if ok, err := m.CanResume(ctx, o, "pc", "wake"); ok || !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("resumed erased owner %t: %v", ok, err)
	}
}

func assertDataRegion(t *testing.T, m Coordinator, q Request) {
	t.Helper()
	ctx := t.Context()
	q.SandboxID, q.OperationID, q.PreferredNode = "pc", "wake", "ae-node"
	q.Resources = Resources{1, 1, 1}
	ae := Node{ID: "ae-node", DataRegion: "ae", Capacity: Resources{100, 100, 100}}
	if err := m.Heartbeat(ctx, ae); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Reserve(ctx, q); !errors.Is(err, ErrCapacity) {
		t.Fatalf("cross-region fallback: %v", err)
	}
	sg := Node{ID: "sg-node", DataRegion: "sg", Capacity: Resources{1, 1, 1}}
	if err := m.Heartbeat(ctx, sg); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		p, err := m.Reserve(ctx, q)
		if err != nil || p.NodeID != sg.ID {
			t.Fatalf("regional placement %d: %+v %v", i, p, err)
		}
	}
	if ok, err := m.CanResume(ctx, q.Owner, q.SandboxID, q.OperationID); !ok || err != nil {
		t.Fatalf("regional resume: %t %v", ok, err)
	}
	sg.DataRegion = "ae"
	if err := m.Heartbeat(ctx, sg); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("relabelled active node: %v", err)
	}
	q.OperationID = "full"
	if _, err := m.Reserve(ctx, q); !errors.Is(err, ErrCapacity) {
		t.Fatalf("cross-region fallback on saturation: %v", err)
	}
}
