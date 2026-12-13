package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
)

func TestCheckpointEvolutionPreservesOptionalDataAndRejectsNewIntents(t *testing.T) {
	var c runCheckpoint
	for _, bad := range []string{
		`{"phase":"STEP_COMMITTED","unversioned":true}`,
		`{"phase":"STEP_COMMITTED","opaque_reasoning":[]}`,
		`{"checkpoint_version":1,"phase":"STEP_COMMITTED"} {}`,
		`{"checkpoint_version":1,"phase":"STEP_COMMITTED","tool_failures":{"unrecognized":1}}`,
		`{"checkpoint_version":1,"phase":"UNKNOWN","optional":true}`,
		`{"checkpoint_version":1,"phase":"TOOL_DISPATCHING","IntentEpoch":2,"optional":true}`,
	} {
		if !errors.Is(c.decode([]byte(bad), "run"), errInvalidCheckpoint) {
			t.Fatalf("accepted invalid state %s", bad)
		}
	}
	const valid = `{"checkpoint_version":1,"phase":"STEP_COMMITTED","future":{"id":9007199254740993}}`
	if err := c.decode([]byte(valid), "run"); err != nil {
		t.Fatal(err)
	}
	c.PlanVerify = true
	out, err := c.encode()
	if err != nil || !bytes.Contains(out, []byte(`"future":{"id":9007199254740993}`)) || !bytes.Contains(out, []byte(`"plan_verify":true`)) {
		t.Fatal("lost additive state or local update", err)
	}
}

func TestRunCheckpointReaderFirstRollout(t *testing.T) {
	ctx := t.Context()
	db, ops := store.NewMemory(), &fixtures{}
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		return batch(emit, call("inspect", "inspect", "{}"))
	}}
	a, b, s := durableReplicas(t, db, &controlledRuns{RunStore: db}, ops, model)
	a.cfg.LegacyCheckpointWrites = true
	if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "rolling", TurnInput{Text: "inspect"}); err != nil {
		t.Fatal(err)
	}
	r, err := a.ExecuteRunStep(ctx, claimStepTest(t, db, "worker"))
	if err != nil || bytes.Contains(r.Checkpoint, []byte("checkpoint_version")) {
		t.Fatal("legacy writer broke a v0 reader", err)
	}
	r, err = b.ExecuteRunStep(ctx, r)
	if err != nil || !bytes.Contains(r.Checkpoint, []byte(`"checkpoint_version":1`)) {
		t.Fatal("new writer failed to promote v0", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(r.Checkpoint, &fields); err != nil {
		t.Fatal(err)
	}
	fields["optional_new"] = json.RawMessage(`{"receipt":"retained"}`)
	raw, _ := json.Marshal(fields)
	r, err = db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, Checkpoint: raw})
	if err != nil {
		t.Fatal(err)
	}
	r, err = a.ExecuteRunStep(ctx, r)
	if err != nil || !bytes.Contains(r.Checkpoint, []byte(`"optional_new":{"receipt":"retained"}`)) ||
		!bytes.Contains(r.Checkpoint, []byte(`"checkpoint_version":1`)) {
		t.Fatal("reader-first replica discarded newer state", err)
	}
	if err := json.Unmarshal(r.Checkpoint, &fields); err != nil {
		t.Fatal(err)
	}
	before := ops.ops.Load()
	fields["checkpoint_version"] = json.RawMessage("2")
	raw, _ = json.Marshal(fields)
	r, err = db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, Checkpoint: raw})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.ExecuteRunStep(ctx, r); !errors.Is(err, fault.ErrMaintenance) {
		t.Fatal("unknown major was executed or treated as a terminal failure", err)
	}
	saved, err := db.GetRun(ctx, s.Owner, r.ID)
	if err != nil || saved.Status != store.RunRunning || !bytes.Equal(saved.Checkpoint, raw) || ops.ops.Load() != before {
		t.Fatal("worker modified a future checkpoint", err)
	}
	if err := db.ReleaseRunLease(ctx, saved); err != nil {
		t.Fatal(err)
	}
	if claim, err := db.ClaimRun(ctx, "older-worker", time.Minute); err != nil || claim != nil {
		t.Fatal("older worker reclaimed an incompatible run", err)
	}
}
