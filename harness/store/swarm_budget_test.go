package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestSwarmOrphanAllocationAfterCancel(t *testing.T) {
	for _, backend := range []string{"postgres", "memory"} {
		t.Run(backend, func(t *testing.T) {
			var repo interface {
				swarmRepository
				SwarmBudgetStore
			}
			if backend == "postgres" {
				p, _ := isolatedDispatchPools(t)
				repo = p
			} else {
				repo = NewMemory()
			}
			ctx := context.Background()
			o := api.Scope{TenantID: newID(), UserID: "owner"}
			_, s, err := repo.EnsureDot(ctx, o)
			if err != nil {
				t.Fatal(err)
			}
			_, err = repo.CreateRun(ctx, Run{Owner: o, SessionID: s.ID, Input: json.RawMessage("{}")})
			if err != nil {
				t.Fatal(err)
			}
			r, err := repo.ClaimRun(ctx, "worker", time.Minute)
			if err != nil || r == nil {
				t.Fatal(err)
			}
			g := newID()
			p := json.RawMessage(`{"scope":"alice","hold":7}`)
			for i := 0; i < 2; i++ {
				if err = repo.RecordSwarmBudget(ctx, *r, g, p); err != nil {
					t.Fatal(err)
				}
			}
			if err = repo.RecordSwarmBudget(ctx, *r, g, json.RawMessage(`{"hold":9}`)); !errors.Is(err, api.ErrConflict) {
				t.Fatal("changed amount accepted", err)
			}
			if err = repo.ReleaseRunLease(ctx, *r); err != nil {
				t.Fatal(err)
			}
			work, err := repo.PendingSwarmBudgets(ctx, 4)
			if err != nil || len(work) != 0 {
				t.Fatal("released hold while resumable", work, err)
			}
			if _, err = repo.CancelRun(ctx, o, r.ID); err != nil {
				t.Fatal(err)
			}
			if err = repo.RecordSwarmBudget(ctx, *r, g, p); !errors.Is(err, ErrStaleLeaseFence) {
				t.Fatal("stale owner modified intent", err)
			}
			work, err = repo.PendingSwarmBudgets(ctx, 4)
			if err != nil || len(work) != 1 || work[0].GroupID != g || work[0].ChildRunID != "" {
				t.Fatal("missing abort", work, err)
			}
			other, err := repo.PendingSwarmBudgets(ctx, 4)
			if err != nil || len(other) != 0 {
				t.Fatal("lost claim isolation", other, err)
			}
			for i := 0; i < 2; i++ {
				if err = repo.AckSwarmBudget(ctx, g, ""); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
