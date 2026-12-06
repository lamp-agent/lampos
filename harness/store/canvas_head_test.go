package store

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
)

func TestOnlyCommittedCanvasRevisionsCanAdvanceAnInflightWriter(t *testing.T) {
	t.Run("memory", func(t *testing.T) { exerciseCanvasHead(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { exerciseCanvasHead(t, NewPostgres(postgresTestPool(t))) })
}

func exerciseCanvasHead(t *testing.T, r canvasRepo) {
	t.Helper()
	ctx := t.Context()
	owner := api.Scope{TenantID: "canvas-head", UserID: newID()}
	_, s, err := r.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	create := func() {
		t.Helper()
		who := canvas.Actor{Type: canvas.User, ID: owner.UserID, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
		edit := canvas.Edit{Action: "create", CanvasID: newID(), OperationID: newID(), Title: "Draft", Kind: "code", Content: "one"}
		if _, err := r.WriteCanvas(ctx, owner, s.ID, who, edit); err != nil {
			t.Fatal(err)
		}
	}
	create()
	create()
	if s, err = AdvancedCanvasHead(ctx, r, s); err != nil || s.LastSeq != 2 {
		t.Fatal("expected two committed receipts", s, err)
	}
	fake := harness.SessionEvent{ID: newID(), Owner: owner, DotID: s.DotID, SessionID: s.ID, Role: api.System, Modality: api.SystemEvent, Text: "Canvas revision recorded."}
	if _, err := r.AppendEvent(ctx, fake, s.LastSeq); err != nil {
		t.Fatal(err)
	}
	create()
	if _, err := AdvancedCanvasHead(ctx, r, s); !errors.Is(err, api.ErrConflict) {
		t.Fatal("trusted an unregistered marker", err)
	}
	rewound, err := r.RewindSession(ctx, owner, s.ID, 2)
	if err != nil {
		t.Fatal(err)
	}
	create()
	advanced, err := AdvancedCanvasHead(ctx, r, rewound)
	if err != nil || advanced.LastSeq != 5 || advanced.ActiveHead() != 5 {
		t.Fatal("failed to cross a canvas-only append from the rewound head", advanced, err)
	}
	rewound, err = r.RewindSession(ctx, owner, s.ID, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.RewindSession(ctx, owner, s.ID, 5); err != nil {
		t.Fatal(err)
	}
	create()
	if _, err := AdvancedCanvasHead(ctx, r, rewound); !errors.Is(err, api.ErrConflict) {
		t.Fatal("crossed a user's redo", err)
	}
}
