package store

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
)

// Spawn authorization must survive the interval between preparing a child and
// admitting it, including both a moved head and a sealed gap below a new head.
func TestSpawnRequiresVisibleOriginalParentEvent(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var repo forkHistoryRepository
			switch backend {
			case "memory":
				repo = NewMemory()
			case "postgres":
				repo = NewPostgres(postgresTestPool(t))
			}
			ctx := t.Context()
			owner := api.Scope{TenantID: newID(), UserID: "user"}
			_, parent, err := repo.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			appendUser := func(room *harness.Session, text string) harness.SessionEvent {
				t.Helper()
				e, err := repo.AppendEvent(ctx, harness.SessionEvent{
					ID: newID(), Owner: owner, SessionID: room.ID, DotID: room.DotID,
					Role: api.User, Modality: api.Text, Text: text,
				}, room.LastSeq)
				if err != nil {
					t.Fatal(err)
				}
				*room, err = repo.Get(ctx, owner, room.ID)
				if err != nil {
					t.Fatal(err)
				}
				return e
			}
			retained := appendUser(&parent, "retained")
			hidden := appendUser(&parent, "previous branch")
			proposal, err := harness.Spawn(parent, hidden, newID())
			if err != nil {
				t.Fatal(err)
			}
			parent, err = repo.RewindSession(ctx, owner, parent.ID, retained.Seq)
			if err != nil {
				t.Fatal(err)
			}
			requireHidden := func() {
				t.Helper()
				if err := repo.CreateTask(ctx, proposal); !errors.Is(err, ErrNotFound) {
					t.Fatalf("hidden original event authorized admission: %v", err)
				}
				page, err := repo.History(ctx, owner, parent.ID, hidden.Seq-1, 1)
				if err != nil || (len(page) > 0 && page[0].ID == hidden.ID) {
					t.Fatalf("history at hidden event: %v, %v", page, err)
				}
			}
			requireHidden()
			appendUser(&parent, "new branch")
			requireHidden()
			proposal.SpawnedFromEventID = retained.ID
			if err := repo.CreateTask(ctx, proposal); err != nil {
				t.Fatalf("visible original event rejected: %v", err)
			}
			fork, err := repo.ForkSession(ctx, owner, parent.ID, newID(), retained.Seq)
			if err != nil {
				t.Fatal(err)
			}
			proposal.ID, proposal.ParentSessionID = newID(), fork.ID
			if err := repo.CreateTask(ctx, proposal); !errors.Is(err, ErrNotFound) {
				t.Fatalf("inherited event authorized as fork-local: %v", err)
			}
			timeline := repo.(rewind.TimelineStore)
			op, err := timeline.BeginTimeline(ctx, owner, rewind.Request{OperationID: newID(), SessionID: parent.ID, Kind: rewind.Rewind, Mode: rewind.ConversationOnly, TargetSeqNo: retained.Seq})
			if err != nil {
				t.Fatal(err)
			}
			proposal.ParentSessionID = parent.ID
			if err := repo.CreateTask(ctx, proposal); !errors.Is(err, api.ErrConflict) {
				t.Fatalf("pending rewind admitted a child: %v", err)
			}
			if _, err := timeline.AdvanceTimeline(ctx, owner, parent.ID, op.OperationID, rewind.Pending, rewind.Completed, ""); err != nil {
				t.Fatal(err)
			}
		})
	}
}
