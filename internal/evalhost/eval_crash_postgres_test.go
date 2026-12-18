package evalhost

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestPostgresCrashEvaluationsNeverClaimPeerWork(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for isolated PostgreSQL crash recovery")
	}
	t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", filepath.Join("..", "..", "deploy", "postgres", "migrations"))
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	sentinel, _, clean, err := nativeCrashStores(ctx, "postgres-valkey", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := clean(); err != nil {
			t.Error(err)
		}
	}()
	o := api.Scope{TenantID: newUUID(), UserID: newUUID()}
	_, s, err := sentinel.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	queued, err := sentinel.CreateRun(ctx, store.Run{Owner: o, SessionID: s.ID, Input: json.RawMessage("{}")})
	if err != nil {
		t.Fatal(err)
	}
	type trial struct {
		result   eval.EpisodeResult
		scenario string
		err      error
	}
	scenarios := []string{"crash_idempotent", "crash_uncertain", "crash_after_result"}
	completed := make(chan trial, len(scenarios))
	for _, scenario := range scenarios {
		go func() {
			driver, err := NewNativeEvalDriver(NativeEvalOptions{})
			if err != nil {
				completed <- trial{scenario: scenario, err: err}
				return
			}
			ep, err := driver.episode(ctx, eval.EpisodeRequest{RunID: "matrix-id"})
			if err != nil {
				completed <- trial{scenario: scenario, err: err}
				return
			}
			// The crash lab opens both pools in its own schema. It never needs Valkey.
			ep.Options.Storage, ep.Options.CrashPostgresDSN = "postgres-valkey", dsn
			if err := runNativeCrash(ctx, ep, scenario, nativeInput{Prompt: "Write and verify the trial record.", Value: "trial record"}); err != nil {
				completed <- trial{scenario: scenario, err: err}
				return
			}
			result, err := ep.Result()
			completed <- trial{result, scenario, err}
		}()
	}
	var results []trial
	for range scenarios {
		results = append(results, <-completed)
	}
	for _, r := range results {
		if r.err != nil {
			t.Errorf("%s: %v", r.scenario, r.err)
			continue
		}
		checkCrashTrial(t, r.result, r.scenario)
	}
	still, err := sentinel.GetRun(ctx, o, queued.ID)
	if err != nil || still.Status != store.RunQueued || still.LeaseEpoch != 0 || still.LeaseOwner != "" {
		t.Fatal("peer trial's queued work was modified", err)
	}
}
