package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
)

type harvestCanvasRepo interface {
	canvasRepo
	evalDocumentReader
}

func TestEvalDocumentStateAt(t *testing.T) {
	t.Run("memory", func(t *testing.T) { testEvalCanvas(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { testEvalCanvas(t, NewPostgres(postgresTestPool(t))) })
}

func testEvalCanvas(t *testing.T, repo harvestCanvasRepo) {
	t.Helper()
	ctx := t.Context()
	o := api.Scope{TenantID: "harvest", UserID: newID()}
	_, s, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	a := canvas.Actor{Type: canvas.User, ID: o.UserID, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	id := newID()
	if _, err := repo.WriteCanvas(ctx, o, s.ID, a, canvas.Edit{Action: "create", OperationID: newID(), CanvasID: id, Title: "Memo", Kind: "markdown", Content: "before"}); err != nil {
		t.Fatal(err)
	}
	e, err := repo.AppendEvent(ctx, harness.SessionEvent{Owner: o, DotID: s.DotID, SessionID: s.ID, ID: newID(), Modality: api.Text, Role: api.User, Text: "Explain the memo"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	child, err := repo.ForkSession(ctx, o, s.ID, newID(), e.Seq)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.WriteCanvas(ctx, o, s.ID, a, canvas.Edit{Action: "update", OperationID: newID(), CanvasID: id, BaseRevision: 1, Content: "after"}); err != nil {
		t.Fatal(err)
	}
	for _, view := range []harness.Session{s, child} {
		v, err := repo.EvalDocumentStateAt(ctx, o, view.ID, e.Seq, view.LineageRevision)
		if err != nil || len(v.Canvases) != 1 || v.Canvases[0].Content != "before" || v.Canvases[0].CurrentRevision != 1 || v.Canvases[0].SessionID != view.ID {
			t.Fatal("expected the original visible revision", v, err)
		}
		if _, err = repo.EvalDocumentStateAt(ctx, o, view.ID, e.Seq, view.LineageRevision+1); !errors.Is(err, api.ErrConflict) {
			t.Fatal("stale branch", err)
		}
		foreign := api.Scope{TenantID: "foreign", UserID: o.UserID}
		if _, err = repo.EvalDocumentStateAt(ctx, foreign, view.ID, e.Seq, view.LineageRevision); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign read", err)
		}
	}
	if err := repo.ArchiveTask(ctx, o, child.ID); err != nil {
		t.Fatal(err)
	}
	state, err := repo.EvalDocumentStateAt(ctx, o, child.ID, e.Seq, child.LineageRevision)
	if err != nil || len(state.Canvases) != 1 {
		t.Fatal("archived view", state, err)
	}
}

type harvestPlanRepo interface {
	runRepository
	evalDocumentReader
}

func TestEvalPlanAtCanonicalBoundary(t *testing.T) {
	t.Run("memory", func(t *testing.T) { testEvalPlanAt(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { db, _ := isolatedDispatchPools(t); testEvalPlanAt(t, db) })
}

func testEvalPlanAt(t *testing.T, repo harvestPlanRepo) {
	t.Helper()
	ctx := t.Context()
	o := api.Scope{TenantID: "eval-plan", UserID: newID()}
	_, s, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	r, err := repo.CreateRun(ctx, Run{Owner: o, SessionID: s.ID, Input: json.RawMessage(`{"text":"Plan"}`)})
	if err != nil {
		t.Fatal(err)
	}
	c, err := repo.ClaimRun(ctx, "harvest", time.Minute)
	if err != nil || c == nil || c.ID != r.ID {
		t.Fatal(c, err)
	}
	l, err := plan.Replace(nil, s.ID, r.ID, plan.Write{Goal: "Complete review", Items: []plan.WriteItem{{ID: "review", Title: "Review"}}})
	if err != nil {
		t.Fatal(err)
	}
	marker := func(text string) harness.SessionEvent {
		return harness.SessionEvent{ID: newID(), Role: api.System, Modality: api.SystemEvent, Text: text}
	}
	x, err := repo.CommitRunStep(ctx, *c, RunStep{Status: RunRunning, Plan: l, Events: []harness.SessionEvent{marker("Plan saved")}})
	if err != nil {
		t.Fatal(err)
	}
	prompt := harness.SessionEvent{ID: newID(), Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: "Status?"}
	if _, err = repo.AppendEvent(ctx, prompt, 1); err != nil {
		t.Fatal(err)
	}
	l2, err := plan.Modify(l, plan.Update{Expected: 1, Changes: []plan.Change{{ID: "review", Status: "completed"}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = repo.CommitRunStep(ctx, x, RunStep{Status: RunCompleted, ExpectedHead: 2, Plan: l2, Events: []harness.SessionEvent{marker("Plan completed")}})
	if err != nil {
		t.Fatal(err)
	}
	v, err := repo.EvalDocumentStateAt(ctx, o, s.ID, 2, s.LineageRevision)
	if err != nil || v.Plan == nil || v.Plan.Revision != 1 || !v.Plan.Open() {
		t.Fatal("later plan leaked into earlier prompt", v, err)
	}
	prompt.ID = newID()
	if _, err := repo.AppendEvent(ctx, prompt, 3); err != nil {
		t.Fatal(err)
	}
	v, err = repo.EvalDocumentStateAt(ctx, o, s.ID, 4, s.LineageRevision)
	if err != nil || v.Plan != nil {
		t.Fatal("completed plan appears active", v, err)
	}
}
