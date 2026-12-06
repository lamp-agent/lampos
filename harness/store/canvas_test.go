package store

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
)

type canvasRepo interface {
	Repository
	LineageStore
	wire.Store
}

func TestCanvasRevisionLineageAndCAS(t *testing.T) {
	t.Run("memory", func(t *testing.T) { exerciseCanvasRepo(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { exerciseCanvasRepo(t, NewPostgres(postgresTestPool(t))) })
}

func exerciseCanvasRepo(t *testing.T, r canvasRepo) {
	t.Helper()
	ctx := t.Context()
	owner := api.Scope{TenantID: "canvas", UserID: newID()}
	_, s, err := r.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	a := wire.Actor{Type: wire.User, ID: owner.UserID, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	id := newID()
	create := wire.Edit{Action: "create", CanvasID: id, OperationID: newID(), Title: "Draft", Kind: "markdown", Content: "original"}
	v1, err := r.WriteCanvas(ctx, owner, s.ID, a, create)
	if err != nil || v1.CurrentRevision != 1 {
		t.Fatal(v1, err)
	}
	if retry, err := r.WriteCanvas(ctx, owner, s.ID, a, create); err != nil || retry.CurrentRevision != 1 {
		t.Fatal(retry, err)
	}
	// SQL allocates the marker inside the same transaction as the document
	// insert. An ID collision on a different owner's document must roll it back.
	foreign := api.Scope{TenantID: "other", UserID: newID()}
	_, fs, err := r.EnsureDot(ctx, foreign)
	if err != nil {
		t.Fatal(err)
	}
	fa := wire.Actor{Type: wire.User, ID: foreign.UserID, AgentID: fs.AgentID, AgentVersion: fs.AgentVersion}
	if _, err = r.WriteCanvas(ctx, foreign, fs.ID, fa, create); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	fresh, err := r.Get(ctx, foreign, fs.ID)
	if err != nil || fresh.LastSeq != 0 {
		t.Fatalf("failed document insert left cursor %d, error %v", fresh.LastSeq, err)
	}
	sibling, err := r.ForkSession(ctx, owner, s.ID, newID(), 1)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	result := make(chan error, 2)
	for _, word := range []string{"blue", "green"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := r.WriteCanvas(ctx, owner, s.ID, a, wire.Edit{Action: "update", CanvasID: id, BaseRevision: 1, OperationID: newID(), Content: word})
			result <- err
		}()
	}
	wg.Wait()
	close(result)
	won, lost := 0, 0
	for err := range result {
		var c *wire.Conflict
		switch {
		case err == nil:
			won++
		case errors.As(err, &c) && c.CurrentRevision == 2:
			lost++
		default:
			t.Fatal(err)
		}
	}
	if won != 1 || lost != 1 {
		t.Fatal(won, lost)
	}
	if _, err := r.ReadCanvas(ctx, owner, sibling.ID, id, 2); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	doc, err := r.WriteCanvas(ctx, owner, sibling.ID, a, wire.Edit{Action: "update", CanvasID: id, BaseRevision: 1, Content: "branch only", OperationID: newID()})
	if err != nil || doc.CurrentRevision != 3 || doc.SessionID != sibling.ID {
		t.Fatal(doc, err)
	}
	hist, err := r.CanvasHistory(ctx, owner, sibling.ID, id, 0, 10)
	if err != nil || len(hist) != 2 || hist[0].Revision != 3 || hist[1].Revision != 1 {
		t.Fatal(hist, err)
	}
	if _, err := r.RewindSession(ctx, owner, s.ID, 1); err != nil {
		t.Fatal(err)
	}
	got, err := r.ReadCanvas(ctx, owner, s.ID, id, 0)
	if err != nil || got.Content != "original" {
		t.Fatal(got, err)
	}
	got, err = r.WriteCanvas(ctx, owner, s.ID, a, wire.Edit{Action: "update", CanvasID: id, BaseRevision: 1, Content: "different future", OperationID: newID()})
	if err != nil || got.CurrentRevision != 4 {
		t.Fatal(got, err)
	}
	if _, err := r.ReadCanvas(ctx, owner, s.ID, id, 2); !errors.Is(err, ErrNotFound) {
		t.Fatal("abandoned revision", err)
	}
	if _, err := r.ReadCanvas(ctx, api.Scope{TenantID: "other", UserID: owner.UserID}, s.ID, id, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := r.RewindSession(ctx, owner, sibling.ID, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadCanvas(ctx, owner, sibling.ID, id, 0); !errors.Is(err, ErrNotFound) {
		t.Fatal("inherited canvas after rewind to empty", err)
	}
	if _, err := r.ReadCanvas(ctx, owner, s.ID, id, 0); err != nil {
		t.Fatal(err)
	}
}

type agentCanvasRepo interface {
	canvasRepo
	RunStore
}

func TestCanvasHistoryPagesBoundEscapedHunks(t *testing.T) {
	ctx := t.Context()
	r := NewMemory()
	o := api.Scope{TenantID: "canvas-budget", UserID: newID()}
	_, s, err := r.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	a := wire.Actor{Type: wire.User, ID: o.UserID, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	e := wire.Edit{CanvasID: newID(), Action: "create", OperationID: newID(), Title: "Long line", Kind: "html"}
	d, err := r.WriteCanvas(ctx, o, s.ID, a, e)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 9; i++ {
		d, err = r.WriteCanvas(ctx, o, s.ID, a, wire.Edit{Action: "update", CanvasID: d.ID, BaseRevision: d.CurrentRevision, OperationID: newID(), Content: strings.Repeat("<", 120<<10) + strings.Repeat("z", i)})
		if err != nil {
			t.Fatal(err)
		}
	}
	next, seen := 0, 0
	for {
		page, err := r.CanvasHistory(ctx, o, s.ID, d.ID, next, 200)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		if seen == 0 && len(page) >= 10 {
			t.Fatal("oversized response was not paged")
		}
		body, err := json.Marshal(page)
		if err != nil || len(body) > 4<<20 {
			t.Fatal("oversized JSON page", len(body), err)
		}
		for _, rev := range page {
			if rev.Revision != 10-seen {
				t.Fatal("missed or repeated revision", rev.Revision, seen)
			}
			seen++
		}
		next = page[len(page)-1].Revision
	}
	if seen != 10 {
		t.Fatal(seen)
	}
}

func TestCanvasPatchAtomicLeaseAndNotification(t *testing.T) {
	t.Run("memory", func(t *testing.T) { exerciseAgentCanvas(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { first, _ := isolatedDispatchPools(t); exerciseAgentCanvas(t, first) })
}

func exerciseAgentCanvas(t *testing.T, r agentCanvasRepo) {
	t.Helper()
	ctx := t.Context()
	owner := api.Scope{TenantID: "agent-canvas", UserID: newID()}
	_, s, err := r.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := r.CreateRun(ctx, Run{ID: newID(), Owner: owner, SessionID: s.ID, Input: json.RawMessage(`{"text":"edit"}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := r.ClaimRun(ctx, "canvas-worker", time.Minute)
	if err != nil || claim == nil || claim.ID != run.ID {
		t.Fatal(claim, err)
	}
	a := wire.Actor{Type: wire.Agent, ID: s.AgentID, AgentID: s.AgentID, AgentVersion: s.AgentVersion, WorkerID: claim.LeaseOwner, RunID: claim.ID, LeaseEpoch: claim.LeaseEpoch}
	id := newID()
	edit := wire.Edit{Action: "create", CanvasID: id, OperationID: newID(), Kind: "code", Language: "go", Title: "Review", Content: "first\nsecond\nthird"}
	if _, err = r.WriteCanvas(ctx, owner, s.ID, a, edit); err != nil {
		t.Fatal(err)
	}
	u := wire.Actor{Type: wire.User, ID: owner.UserID, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	if _, err = r.WriteCanvas(ctx, owner, s.ID, u, wire.Edit{Action: "update", CanvasID: id, OperationID: newID(), BaseRevision: 1, Content: "first!\nsecond\nthird"}); err != nil {
		t.Fatal(err)
	}
	old, next := "third", "third!"
	patch := wire.Edit{Action: "patch", CanvasID: id, OperationID: newID(), BaseRevision: 1, Operations: []wire.Operation{{OldStr: &old, NewStr: &next}}}
	doc, err := r.WriteCanvas(ctx, owner, s.ID, a, patch)
	if err != nil || doc.Content != "first!\nsecond\nthird!" || doc.CurrentRevision != 3 {
		t.Fatal(doc, err)
	}
	if _, err = r.WriteCanvas(ctx, owner, s.ID, a, patch); err != nil {
		t.Fatal(err)
	}
	bad := patch
	bad.OperationID = newID()
	before, after := "first", "agent"
	bad.Operations = []wire.Operation{{OldStr: &before, NewStr: &after}}
	if _, err = r.WriteCanvas(ctx, owner, s.ID, a, bad); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if err = r.ReleaseRunLease(ctx, *claim); err != nil {
		t.Fatal(err)
	}
	if _, err = r.WriteCanvas(ctx, owner, s.ID, a, patch); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("stale retry", err)
	}
	events, err := r.ListRunEvents(ctx, owner, s.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range events {
		if strings.HasPrefix(e.Type, "agent.canvas.") {
			n++
			if strings.Contains(string(e.Data), "first") {
				t.Fatal("content in receipt")
			}
			if e.Type == "agent.canvas.user_updated" && e.RunID != "" {
				t.Fatal("user write assigned to run")
			}
		}
	}
	if n != 3 {
		t.Fatal(n)
	}
}
