package scheduler

import (
	"errors"
	"github.com/lamp-agent/lampos/api"
	"testing"
)

func TestSpeculativeNodePressure(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var pool Coordinator
			var err error
			if backend == "memory" {
				pool, err = NewMemory(Config{})
			} else {
				db, _ := schedulerPostgresPools(t)
				provisionSchedulerOwner(t, db, api.Scope{TenantID: "tenant", UserID: "owner"})
				pool, err = NewPostgres(db, Config{})
			}
			if err != nil {
				t.Fatal(err)
			}
			owner := api.Scope{TenantID: "tenant", UserID: "owner"}
			ctx := t.Context()
			hint := WithSpeculation(ctx)
			node := Node{ID: "worker", Capacity: Resources{100, 100, 100}, OtherUsed: Resources{1, 80, 0}}
			beat := func() {
				t.Helper()
				if err := pool.Heartbeat(ctx, node); err != nil {
					t.Fatal(err)
				}
			}
			beat()
			req := Request{Owner: owner, SandboxID: "pc", OperationID: "one", PreferredNode: node.ID, Resources: Resources{1, 1, 1}}
			if _, err := pool.Reserve(hint, req); err != nil {
				t.Fatal("80% must admit", err)
			}
			if ok, err := pool.CanResume(hint, owner, "pc", "one"); ok || !errors.Is(err, ErrCapacity) {
				t.Fatal("81% resume", ok, err)
			}
			if ok, err := pool.CanResume(ctx, owner, "pc", "one"); !ok || err != nil {
				t.Fatal("real resume", ok, err)
			}
			req.OperationID = "two"
			if _, err := pool.Reserve(hint, req); !errors.Is(err, ErrCapacity) {
				t.Fatal("81% reserve", err)
			}
			node.OtherUsed.MemoryBytes = 0
			node.MemoryPressure = true
			beat()
			if _, err := pool.Reserve(hint, req); !errors.Is(err, ErrCapacity) {
				t.Fatal("host watermark", err)
			}
			if _, err := pool.Reserve(ctx, req); err != nil {
				t.Fatal("real reservation must still succeed", err)
			}
			node.MemoryPressure = false
			beat()
			if ok, err := pool.CanResume(hint, owner, "pc", "one"); !ok || err != nil {
				t.Fatal("did not recover", ok, err)
			}
		})
	}
}
