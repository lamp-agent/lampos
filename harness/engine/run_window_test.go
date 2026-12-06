package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestRunContinuesItsToolBatchAcrossCallAndCompaction(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &controlledRuns{RunStore: db}
	count := 0
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		count++
		switch count {
		case 1:
			return batch(emit, call("effect", "inspect", "{}"))
		case 2:
			raw, _ := json.Marshal(req.Messages)
			if strings.Contains(string(raw), "interleaved") || !strings.Contains(string(raw), "my original request") || req.Messages[len(req.Messages)-1].ToolCallID != "effect" {
				return errors.New("resumed model lost its submitted turn or tool result")
			}
			return finish(emit)
		}
		return errors.New("unexpected inference")
	}}
	a, b, s := durableReplicas(t, db, queue, &fixtures{}, model)
	if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "operation", TurnInput{Text: "my original request"}); err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "A")
	var err error
	r, err = a.ExecuteRunStep(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	r, err = a.ExecuteRunStep(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	appendEvent := func(e harness.SessionEvent) {
		t.Helper()
		cur, err := db.Get(ctx, s.Owner, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		e.ID, e.SessionID, e.DotID, e.Owner = uuid(), s.ID, s.DotID, s.Owner
		if _, err = db.AppendEvent(ctx, e, cur.LastSeq); err != nil {
			t.Fatal(err)
		}
	}
	appendEvent(harness.SessionEvent{Role: api.User, Modality: api.AudioCall, Call: &harness.CallTurn{CallID: "call", TurnID: "final"}, Text: "interleaved dictated note"})
	r, err = a.ExecuteRunStep(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	w, err := db.Recall(ctx, s.Owner, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := a.history(ctx, s, w)
	if err != nil {
		t.Fatal(err)
	}
	if len(replayed) != 4 || replayed[2].ToolCallID != "effect" || replayed[3].Parts[0].Text != "interleaved dictated note" {
		t.Fatal(replayed)
	}
	appendEvent(harness.SessionEvent{Role: api.System, Modality: api.Summary, Text: "interleaved summary", CoveredThrough: w.Head})
	if err = db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	r = claimStepTest(t, db, "B")
	r, err = b.ExecuteRunStep(ctx, r)
	if err != nil || r.Status != store.RunCompleted || count != 2 {
		t.Fatal(r, err, count)
	}
}

func TestWorkerDelegationRequiresGrantAndTrustedAuthority(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &controlledRuns{RunStore: db}
	a, _, s := durableReplicas(t, db, queue, &fixtures{}, providers.Loopback{})
	child, err := harness.Manual(harness.Dot{ID: s.DotID, Owner: s.Owner}, uuid(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.CreateTask(ctx, child); err != nil {
		t.Fatal(err)
	}
	origin, err := a.append(ctx, &child, harness.SessionEvent{Role: api.User, Modality: api.Text, Text: "delegate"})
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultWorkerProfile()
	p.ToolNames = []string{"spawn_subagent"}
	a.cfg.Worker = p
	hasSpawn := func(p HarnessProfile) bool {
		defs, err := a.definitions(ctx, child, p)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range defs {
			if d.Name == "spawn_subagent" {
				return true
			}
		}
		return false
	}
	if hasSpawn(p) {
		t.Fatal("worker advertised delegation without a trusted authority")
	}
	a.cfg.ChildGrant = func(_ context.Context, parent, target harness.Session, p HarnessProfile) (json.RawMessage, error) {
		if parent.ID != child.ID || target.ParentSessionID != child.ID {
			return nil, errors.New("wrong actor")
		}
		return nil, api.ErrForbidden // signer rejects this lineage at its depth limit
	}
	if !hasSpawn(p) || hasSpawn(DefaultWorkerProfile()) {
		t.Fatal("profile enforcement for delegated worker")
	}
	_, err = a.Spawn(ctx, child, origin, SpawnRequest{Task: "grandchild", OperationID: "new"})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	a.cfg.ChildGrant = func(_ context.Context, parent, target harness.Session, p HarnessProfile) (json.RawMessage, error) {
		if parent.ID != child.ID || target.ParentSessionID != child.ID {
			return nil, errors.New("wrong actor")
		}
		return json.RawMessage(`{"depth":1}`), nil
	}
	nested, err := a.Spawn(ctx, child, origin, SpawnRequest{Task: "permitted", OperationID: "permitted"})
	if err != nil || nested.ParentSessionID != child.ID {
		t.Fatal(nested, err)
	}
	a.cfg.ChildGrant = func(context.Context, harness.Session, harness.Session, HarnessProfile) (json.RawMessage, error) {
		return nil, errors.New("an already committed delegation must keep its original parent grant")
	}
	again, err := a.Spawn(ctx, child, origin, SpawnRequest{Task: "permitted", OperationID: "permitted"})
	if err != nil || again.ID != nested.ID {
		t.Fatal(again, err)
	}
	_, err = a.Spawn(ctx, child, origin, SpawnRequest{Task: "changed", OperationID: "permitted"})
	if !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed retry was accepted", err)
	}
	rows, err := db.ListRuns(ctx, s.Owner, child.ID, 20)
	if err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
}
