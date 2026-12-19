package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestMemoryTurnQueue(t *testing.T) {
	db := NewMemory()
	exerciseTurnQueue(t, db, db)
	exerciseConcurrentTurnQueue(t, db, db)
}

func TestPostgresTurnQueue(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseTurnQueue(t, a, b)
	exerciseConcurrentTurnQueue(t, a, b)
}

func TestQueueControlsDistinguishActorsSharingAnID(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db runRepository = NewMemory()
			if backend == "postgres" {
				db, _ = isolatedDispatchPools(t)
			}
			ctx := t.Context()
			owner := api.Scope{TenantID: "queue-actor-test", UserID: newID()}
			_, session, err := db.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			newRun := func(actorType string) Run {
				input, err := json.Marshal(map[string]any{"text": "plan", "participant": api.Participant{ActorID: "alex", ActorType: actorType, DisplayName: "Alex"}})
				if err != nil {
					t.Fatal(err)
				}
				run, err := db.CreateRun(ctx, Run{SessionID: session.ID, Owner: owner, Input: input})
				if err != nil {
					t.Fatal(err)
				}
				return run
			}
			active := newRun("HUMAN")
			claim, err := db.ClaimRun(ctx, "worker", time.Minute)
			if err != nil || claim == nil || claim.ID != active.ID {
				t.Fatal("wrong leased run", err)
			}
			newRun("AGENT")
			human := api.WithInitiatingParticipant(ctx, api.Participant{ActorID: "alex", ActorType: "HUMAN"})
			agent := api.WithInitiatingParticipant(ctx, api.Participant{ActorID: "alex", ActorType: "AGENT"})
			if _, err = db.AddSteer(human, owner, session.ID, "known", "hello"); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"known", "new"} {
				if _, err = db.AddSteer(agent, owner, session.ID, key, "hello"); !errors.Is(err, api.ErrForbidden) {
					t.Fatal("steered a different actor's run", err)
				}
			}
			if _, err = db.CancelTurn(human, owner, active.ID, true); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("cleared a different actor's queued turn", err)
			}
		})
	}
}

func exerciseTurnQueue(t *testing.T, a, b runRepository) {
	t.Helper()
	ctx := t.Context()
	o := api.Scope{TenantID: "turn-queue", UserID: newID()}
	foreign := api.Scope{TenantID: "other-rack", UserID: o.UserID}
	_, sess, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	sid := sess.ID
	const directives = `{"response_directives":"use attachment cards"}`
	submit := func(input, overrides string) Run {
		t.Helper()
		r, err := a.CreateRun(ctx, Run{Owner: o, SessionID: sid, Input: json.RawMessage(input), Overrides: json.RawMessage(overrides)})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	claim := func(repo runRepository, id string) Run {
		t.Helper()
		r, err := repo.ClaimRun(ctx, "worker-"+newID(), time.Minute)
		if err != nil || r == nil || r.ID != id {
			t.Fatalf("claim %s: %+v %v", id, r, err)
		}
		return *r
	}
	assertPositions := func(ids ...string) {
		t.Helper()
		items, err := b.ListQueue(ctx, o, sid)
		if err != nil || len(items) != len(ids) {
			t.Fatal("pending", items, err)
		}
		for i, id := range ids {
			if items[i].ID != id || items[i].Position != i+1 || items[i].Status != "PENDING" {
				t.Fatal("position", items)
			}
		}
	}
	first := submit(`{"Text":"first"}`, directives)
	first = claim(b, first.ID)
	external := submit(`{"Text":"from interop","untrusted_interop":true}`, directives)
	if _, err := b.PromoteQueue(ctx, o, sid, external.ID); !errors.Is(err, api.ErrConflict) {
		t.Fatal("external turn adopted owner steering privileges", err)
	}
	if err := b.DeleteQueue(ctx, o, sid, external.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := b.ListQueue(ctx, foreign, sid); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign queue read", err)
	}
	if _, err := b.AddSteer(ctx, foreign, sid, "one", "foreign"); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign steer", err)
	}
	selection := canvas.Selection{CanvasID: newID(), BaseRevision: 2, StartLine: 3, EndLine: 3, SelectedText: "retained line"}
	ref, err := json.Marshal(selection)
	if err != nil {
		t.Fatal(err)
	}
	second := submit(`{"Text":"with picture","Images":[{"uri":"s3://test/image","mime":"image/png"}],"canvas_selection":`+string(ref)+`}`, directives)
	third := submit(`{"text":"original","canvas_selection":`+string(ref)+`}`, directives)
	fourth := submit(`{"Text":"restricted"}`, `{"computer_access":false}`)
	assertPositions(second.ID, third.ID, fourth.ID)
	if _, err := b.PromoteQueue(ctx, o, sid, fourth.ID); !errors.Is(err, api.ErrConflict) {
		t.Fatal("dropped restriction", err)
	}
	edit := "edited"
	pos := 1
	if _, err := a.EditQueue(ctx, o, sid, third.ID, QueuePatch{Text: &edit, Position: &pos}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateRun(ctx, third); err != nil {
		t.Fatal("original idempotency receipt after edit", err)
	}
	assertPositions(third.ID, second.ID, fourth.ID)
	if r, err := a.ClaimRun(ctx, "other-worker", time.Minute); err != nil || r != nil {
		t.Fatal("reserved turn dispatched early", r, err)
	}
	direct, err := a.AddSteer(ctx, o, sid, "one", "steer one")
	if err != nil || direct.RunID != first.ID {
		t.Fatal("add steer", direct, err)
	}
	if _, err := b.AddSteer(ctx, o, sid, "one", "changed"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("conflicting retry", err)
	}
	promoted, err := b.PromoteQueue(ctx, o, sid, second.ID)
	if err != nil || promoted.RunID != first.ID {
		t.Fatal("promote with same BFF directives", promoted, err)
	}
	if replay, err := a.PromoteQueue(ctx, o, sid, second.ID); err != nil || replay != promoted {
		t.Fatal("promotion replay", replay, err)
	}
	assertPositions(third.ID, fourth.ID)
	if r, err := a.GetRun(ctx, o, second.ID); err != nil || r.Status != RunCanceled {
		t.Fatal("promoted reservation", r, err)
	}
	if h, err := a.Get(ctx, o, sid); err != nil || h.LastSeq != 0 {
		t.Fatal("steers entered history outside model boundary", h, err)
	}
	applied, err := b.DrainSteers(ctx, first)
	if err != nil || len(applied) != 2 || applied[0].ID != direct.ID || applied[1].ID != promoted.ID || applied[0].Subtype != "STEER" || applied[1].Modality != api.Image || len(applied[1].Media) != 1 {
		t.Fatal("drain order, history and attachment", applied, err)
	}
	if applied[0].CanvasSelection != nil || applied[1].CanvasSelection == nil || *applied[1].CanvasSelection != selection {
		t.Fatalf("promotion lost the original selection: %+v", applied)
	}
	applied[1].CanvasSelection.SelectedText = "worker-local change"
	if err := a.ReleaseRunLease(ctx, first); err != nil {
		t.Fatal(err)
	}
	recovered := claim(a, first.ID)
	if _, err := b.DrainSteers(ctx, first); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("old fence", err)
	}
	replay, err := a.DrainSteers(ctx, recovered)
	if err != nil || len(replay) != 2 || replay[1].Seq != 2 {
		t.Fatal("restore same checkpoint model window", replay, err)
	}
	if replay[1].CanvasSelection == nil || *replay[1].CanvasSelection != selection {
		t.Fatal("replacement worker received a different selection", replay[1])
	}
	history, err := a.History(ctx, o, sid, 0, 10)
	if err != nil || len(history) != 2 || history[0].Subtype != "STEER" || history[1].ID != promoted.ID {
		t.Fatal("canonical duplicate or missing subtype", history, err)
	}
	if _, err := a.AddSteer(ctx, o, sid, "late", "arrived during final inference"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CommitRunStep(ctx, recovered, RunStep{Status: RunCompleted}); err != nil {
		t.Fatal("finish", err)
	}
	late, err := b.AddSteer(ctx, o, sid, "late", "arrived during final inference")
	if err != nil || late.Status != "EXPIRED" || late.RunID != first.ID {
		t.Fatal("discard at terminal", late, err)
	}
	journal, err := a.ListRunEvents(ctx, o, sid, 0, 100)
	appliedCount, expiredCount := 0, 0
	for _, e := range journal {
		switch e.Type {
		case "agent.steer.applied":
			appliedCount++
		case "agent.steer.expired":
			expiredCount++
		}
	}
	if err != nil || appliedCount != 2 || expiredCount != 1 {
		t.Fatal("steer receipts", appliedCount, expiredCount, err)
	}
	assertPositions(fourth.ID)
	next := claim(a, third.ID)
	if contracts.ContentOf(next).Text != edit {
		t.Fatal("worker received stale edited text", string(next.Input))
	}
	if sel := contracts.ContentOf(next).CanvasSelection; sel == nil || *sel != selection {
		t.Fatal("editing the queued instruction lost its selection")
	}
	if err := a.DeleteQueue(ctx, o, sid, fourth.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteQueue(ctx, o, sid, fourth.ID); err != nil {
		t.Fatal("delete retry", err)
	}
	if _, err := a.CancelTurn(ctx, o, next.ID, false); err != nil {
		t.Fatal(err)
	}
	assertPositions()
}

func exerciseConcurrentTurnQueue(t *testing.T, a, b runRepository) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "concurrent", UserID: newID()}
	_, session, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	sid := session.ID
	const n = 9
	var submitted [n]Run
	var errs [n]error
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db := []runRepository{a, b}[i%2]
			submitted[i], errs[i] = db.CreateRun(WithTurnQueue(ctx, true), Run{Owner: o, SessionID: sid, Input: json.RawMessage(fmt.Sprintf(`{"Text":"turn %d"}`, i))})
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal("concurrent admission", err)
		}
	}
	pending, err := a.ListQueue(ctx, o, sid)
	if err != nil || len(pending) != n-1 {
		t.Fatal("one immediate reservation", len(pending), err)
	}
	head, err := b.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || head == nil {
		t.Fatal("explicit enqueue on idle", err)
	}
	for i, q := range pending {
		if q.Position != i+1 || q.ID == head.ID {
			t.Fatal("positions", pending)
		}
	}
	// Separate replicas race a terminal commit against an edit. Only the
	// committed head may be dispatched and a dispatched reservation is immutable.
	raceEdit := make(chan error, 1)
	go func() {
		pos := 1
		_, err := b.EditQueue(ctx, o, sid, pending[1].ID, QueuePatch{Position: &pos})
		raceEdit <- err
	}()
	if _, err := a.CancelTurn(ctx, o, head.ID, false); err != nil {
		t.Fatal(err)
	}
	if err := <-raceEdit; err != nil && !errors.Is(err, api.ErrConflict) {
		t.Fatal("concurrent edit", err)
	}
	next, err := a.ClaimRun(ctx, "next", time.Minute)
	if err != nil || next == nil || next.ID != pending[0].ID && next.ID != pending[1].ID {
		t.Fatal("head lost", next, err)
	}
	stopped, err := b.CancelTurn(ctx, o, next.ID, true)
	if err != nil || stopped.LeaseEpoch != next.LeaseEpoch+1 || stopped.Status != RunCanceled {
		t.Fatal("atomic clear", stopped, err)
	}
	if _, err := a.CommitRunStep(ctx, *next, RunStep{Status: RunCompleted}); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("canceled lease", err)
	}
	for _, run := range submitted {
		r, err := a.GetRun(ctx, o, run.ID)
		if err != nil || r.Status != RunCanceled {
			t.Fatal("uncleared turn", r, err)
		}
	}
	if q, err := b.ListQueue(ctx, o, sid); err != nil || len(q) != 0 {
		t.Fatal("queue after clear", q, err)
	}
	if r, err := b.ClaimRun(ctx, "worker", time.Minute); err != nil || r != nil {
		t.Fatal("dispatched canceled reservation", r, err)
	}
}
