package gateway

import (
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestCanvasRewindKeepsCursorAndDropsHiddenMetadata(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "canvases", UserID: "editor"}
	_, room, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	actor := canvas.Actor{Type: canvas.User, ID: owner.UserID, AgentID: room.AgentID, AgentVersion: room.AgentVersion}
	id := newUUID()
	if _, err := db.WriteCanvas(ctx, owner, room.ID, actor, canvas.Edit{Action: "create", CanvasID: id, OperationID: "create", Title: "private draft", Kind: "markdown", Content: "body"}); err != nil {
		t.Fatal(err)
	}
	s := &service{repo: db, runs: db}
	page := func() store.RunEvent {
		t.Helper()
		r, err := s.localWorkbench(ctx, workbenchRequest{Action: "stream", Owner: owner, ID: room.ID, Limit: 10})
		if err != nil || len(r.Events) != 1 {
			t.Fatalf("canvas journal page %+v: %v", r.Events, err)
		}
		return r.Events[0]
	}
	before := page()
	if before.Type != "agent.canvas.created" || !strings.Contains(string(before.Data), id) {
		t.Fatal("missing created receipt", before)
	}
	if _, err := db.RewindSession(ctx, owner, room.ID, 0); err != nil {
		t.Fatal(err)
	}
	after := page()
	if after.Seq != before.Seq || after.Type != "agent.stream.cursor" || after.RunID != "" || len(after.Data) != 0 {
		t.Fatal("inactive revision exposed via SSE", after)
	}
}
