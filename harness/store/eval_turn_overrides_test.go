package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type overridesRepository interface {
	runRepository
	RunOverridesAt(context.Context, api.Scope, string, uint64) (json.RawMessage, error)
}

func TestMemoryEvalTurnOverrides(t *testing.T) { exerciseEvalTurnOverrides(t, NewMemory()) }

func TestPostgresEvalTurnOverrides(t *testing.T) {
	db, _ := isolatedDispatchPools(t)
	exerciseEvalTurnOverrides(t, db)
}

func exerciseEvalTurnOverrides(t *testing.T, db overridesRepository) {
	t.Helper()
	ctx := context.Background()
	owner := api.Scope{TenantID: "eval-origin", UserID: newID()}
	foreign := api.Scope{TenantID: "eval-foreign", UserID: owner.UserID}
	_, s, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := db.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Input: json.RawMessage(`{"text":"hello"}`), Overrides: json.RawMessage(`{"max_steps":3}`)})
	if err != nil {
		t.Fatal(err)
	}
	fence, err := db.ClaimRun(ctx, "eval-origin-test", time.Minute)
	if err != nil || fence == nil || fence.ID != run.ID {
		t.Fatal(fence, err)
	}
	_, err = db.CommitRunStep(ctx, *fence, RunStep{Status: RunCompleted, Checkpoint: json.RawMessage(`{"OriginSeq":1}`), Events: []harness.SessionEvent{
		{ID: newID(), Role: api.User, Modality: api.Text, Text: "hello"},
		{ID: newID(), Role: api.Assistant, Modality: api.Text, Text: "hi"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := db.RunOverridesAt(ctx, owner, s.ID, 1)
	var overrides struct {
		Steps int `json:"max_steps"`
	}
	if err != nil || json.Unmarshal(raw, &overrides) != nil || overrides.Steps != 3 {
		t.Fatal(string(raw), err)
	}
	if v, err := db.RunOverridesAt(ctx, owner, s.ID, 2); err != nil || len(v) != 0 {
		t.Fatal(string(v), err)
	}
	if v, err := db.RunOverridesAt(ctx, foreign, s.ID, 1); !errors.Is(err, ErrNotFound) || len(v) != 0 {
		t.Fatal(string(v), err)
	}
}
