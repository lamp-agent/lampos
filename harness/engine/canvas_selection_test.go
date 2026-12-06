package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestCanvasSelectionSurvivesPromotionRetryAndTakeover(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "canvas", UserID: "writer"}
	_, room, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := db.WriteCanvas(ctx, owner, room.ID, wire.Actor{Type: wire.User, ID: owner.UserID, AgentID: room.AgentID, AgentVersion: room.AgentVersion}, wire.Edit{
		Action: "create", CanvasID: uuid(), OperationID: "seed", Title: "Working copy", Kind: "markdown", Content: "one\ntwo\nthree\nfour\nfive\nsix\nseven",
	})
	if err != nil {
		t.Fatal(err)
	}
	selection := func(line int, content string) *wire.Selection {
		return &wire.Selection{CanvasID: doc.ID, BaseRevision: 1, StartLine: line, EndLine: line, SelectedText: content}
	}
	visits := 0
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		visits++
		tail := r.Messages[len(r.Messages)-1]
		if tail.Role != api.User || len(tail.Parts) != 1 || !strings.Contains(tail.Parts[0].Text, "Selected lines 6-6") || !strings.Contains(tail.Parts[0].Text, "6 | six") {
			return fmt.Errorf("missing promoted selection at model tail: %+v", tail)
		}
		if visits == 1 {
			return batch(emit, call("read", "canvas_read", fmt.Sprintf(`{"canvas_id":"%s","revision":1}`, doc.ID)))
		}
		return emit(providers.ChatDelta{Text: "Done."})
	}}
	q := &controlledRuns{RunStore: db}
	newReplica := func(id string) *DynamicHarness {
		h, err := NewProfileFixture(Config{Store: db, Durable: q, RuntimeID: id, Primary: DefaultPrimaryProfile(), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.Close)
		return h
	}
	first, second := newReplica("canvas-1"), newReplica("canvas-2")
	if _, err := first.SubmitRun(ctx, owner, room.ID, "invalid-text", TurnInput{Text: "edit", CanvasSelection: selection(2, "other")}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("unverified selected text", err)
	}
	original := TurnInput{Text: "edit", CanvasSelection: selection(1, "one")}
	r, err := first.SubmitRun(ctx, owner, room.ID, "current", original)
	if err != nil {
		t.Fatal(err)
	}
	if retry, e := second.SubmitRun(ctx, owner, room.ID, "current", original); e != nil || retry.ID != r.ID {
		t.Fatal("selection idempotency", e)
	}
	if _, e := second.SubmitRun(ctx, owner, room.ID, "current", TurnInput{Text: "edit", CanvasSelection: selection(2, "two")}); !errors.Is(e, api.ErrConflict) {
		t.Fatal("different selection reused request", e)
	}
	r = claimStepTest(t, db, "canvas-1")
	queued, err := first.SubmitRun(store.WithTurnQueue(ctx, true), owner, room.ID, "next", TurnInput{Text: "focus here instead", CanvasSelection: selection(6, "six")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.PromoteQueue(ctx, owner, room.ID, queued.ID); err != nil {
		t.Fatal(err)
	}
	active := first
	for i := 0; i < 12 && r.Status == store.RunRunning; i++ {
		r, err = active.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		if active == first && visits == 1 {
			if err = db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			active = second
			r = claimStepTest(t, db, "canvas-2")
		}
	}
	if visits != 2 || r.Status != store.RunCompleted {
		t.Fatalf("model calls=%d final status=%s error=%s", visits, r.Status, r.LastError)
	}
}
