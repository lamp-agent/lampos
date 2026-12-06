package store

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestDefconPausesAndResumesQueuedMemoryWeaver(t *testing.T) {
	c, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			if err = c.Override(t.Context(), defcon.Normal); err != nil {
				t.Fatal(err)
			}
			var db runRepository = NewMemory()
			if backend == "postgres" {
				db, _ = isolatedDispatchPools(t)
			}
			ctx := t.Context()
			owner := api.Scope{TenantID: "weave", UserID: newID()}
			_, s, err := db.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			weave, err := db.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Origin: OriginMemoryWeave, Kind: KindMemoryWeave, Input: json.RawMessage(`{}`)})
			if err != nil {
				t.Fatal(err)
			}
			if err = c.Override(ctx, defcon.SafeReadonly); err != nil {
				t.Fatal(err)
			}
			if run, e := db.ClaimRun(ctx, "worker", time.Minute); e != nil || run != nil {
				t.Fatal("claimed under read-only", run, e)
			}
			if err = c.Override(ctx, defcon.ShedLuxury); err != nil {
				t.Fatal(err)
			}
			if run, err := db.ClaimRun(ctx, "worker", time.Minute); err != nil || run != nil {
				t.Fatal(run, err)
			}
			if err = c.Override(ctx, defcon.Normal); err != nil {
				t.Fatal(err)
			}
			run, err := db.ClaimRun(ctx, "worker", time.Minute)
			if err != nil || run == nil || run.ID != weave.ID {
				t.Fatal(run, err)
			}
		})
	}
}
