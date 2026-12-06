package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Losing the runtime at this boundary also loses any deferred cleanup.
// Observe the actual writer state and ignore cleanup from the retired worker.
type crashAfterToolCommit struct {
	*store.Memory
	crashed, readyAtCommit bool
	closures, lateClosures int
}

func (db *crashAfterToolCommit) FinishJobMutation(ctx context.Context, owner api.Scope, session, key string) error {
	if db.crashed {
		db.lateClosures++
		return nil
	}
	db.closures++
	return db.Memory.FinishJobMutation(ctx, owner, session, key)
}

func (db *crashAfterToolCommit) CommitRunStep(ctx context.Context, run store.Run, delta store.RunStep) (store.Run, error) {
	next, err := db.Memory.CommitRunStep(ctx, run, delta)
	if err != nil || db.crashed || len(delta.Events) != 1 || delta.Events[0].Role != api.Tool {
		return next, err
	}
	db.crashed = true
	_, db.readyAtCommit, err = db.Memory.MutationGeneration(ctx, run.Owner, run.SessionID)
	if err != nil {
		return store.Run{}, err
	}
	return store.Run{}, errSimulatedCodeCrash
}

func TestMutationFenceReleasedBeforeLosingToolCheckpointReply(t *testing.T) {
	for _, tc := range []struct {
		name      string
		operation providers.ToolCall
		closures  int
	}{
		{"direct", call("write", "file_write", `{"value":"v2"}`), 1},
		{"script", codeCall("outer", `return tools.file_write({value:"v2"})`), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db := &crashAfterToolCommit{Memory: store.NewMemory()}
			queue := &crashCodeStore{RunStore: db}
			reg := newPrefetchTools()
			calls := []providers.ToolCall{tc.operation}
			first, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
			created, err := first.SubmitRun(ctx, s.Owner, s.ID, "write-once", TurnInput{Text: "Update file"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = untilCodeStops(t, first, claimStepTest(t, db.Memory, "first"))
			if !errors.Is(err, errSimulatedCodeCrash) || !db.readyAtCommit || db.closures != tc.closures || db.lateClosures != 0 {
				t.Fatalf("commit err=%v usable=%v closures=%d late=%d", err, db.readyAtCommit, db.closures, db.lateClosures)
			}
			saved, err := db.GetRun(ctx, s.Owner, created.ID)
			var cp runCheckpoint
			if err != nil || json.Unmarshal(saved.Checkpoint, &cp) != nil || cp.ToolIntent != nil || cp.Phase != phaseCommitted {
				t.Fatalf("saved checkpoint err=%v phase=%s", err, cp.Phase)
			}
			if err := db.ReleaseRunLease(ctx, saved); err != nil {
				t.Fatal(err)
			}
			second, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
			resumed, err := untilCodeStops(t, second, claimStepTest(t, db.Memory, "second"))
			_, usable, genErr := db.MutationGeneration(ctx, s.Owner, s.ID)
			if err != nil || resumed.Status != store.RunCompleted || reg.writes.Load() != 1 || genErr != nil || !usable {
				t.Fatalf("resumed=%s err=%v writes=%d usable=%v generation err=%v", resumed.Status, err, reg.writes.Load(), usable, genErr)
			}
		})
	}
}
