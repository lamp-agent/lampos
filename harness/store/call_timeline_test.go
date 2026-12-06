package store

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func timelinePrimary(t *testing.T, repo Repository) harness.Session {
	t.Helper()
	_, s, err := repo.EnsureDot(t.Context(), api.Scope{TenantID: "call-timeline", UserID: newID()})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func timelineFinal(s harness.Session) harness.SessionEvent {
	latency := int64(94)
	return harness.SessionEvent{
		ID: newID(), SessionID: s.ID, DotID: s.DotID, Owner: s.Owner,
		Role: api.Assistant, Modality: api.VideoCall, Text: "final spoken reply",
		Call:  &harness.CallTurn{CallID: newID(), TurnID: "turn-one", TTFAMs: &latency},
		Media: []api.Attachment{{URI: "artifact://00000000-0000-8000-8000-000000000001", MIME: "image/jpeg"}},
	}
}

type timelineRepository interface {
	runRepository
	WorkbenchHistoryStore
}

func TestMemoryCallTimeline(t *testing.T) {
	repo := NewMemory()
	exerciseCallTimeline(t, repo, repo)
}

func TestPostgresCallTimeline(t *testing.T) {
	writer, reader := isolatedDispatchPools(t)
	exerciseCallTimeline(t, writer, reader)
}

func exerciseCallTimeline(t *testing.T, writer, reader timelineRepository) {
	t.Helper()
	ctx := t.Context()
	s := timelinePrimary(t, writer)
	run, err := writer.CreateRun(ctx, Run{Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	final := timelineFinal(s)
	*final.Call.TTFAMs = 0
	stored, err := writer.AppendEvent(ctx, final, 0)
	if err != nil || stored.Seq != 1 {
		t.Fatalf("append final: %+v, %v", stored, err)
	}
	if _, err = reader.CancelRun(ctx, s.Owner, run.ID); err != nil {
		t.Fatal(err)
	}
	next := timelineFinal(s)
	next.Call.CallID = final.Call.CallID
	next.Call.TurnID = "turn-two"
	if _, err := writer.AppendEvent(ctx, next, 1); err != nil {
		t.Fatal(err)
	}
	if replay, err := reader.AppendEvent(ctx, final, 0); err != nil || !reflect.DeepEqual(replay, stored) {
		t.Fatalf("replayed final: %+v, %v", replay, err)
	}
	withoutObservation := final
	withoutObservation.Call = final.Call.Clone()
	withoutObservation.Call.TTFAMs = nil
	if _, err := reader.AppendEvent(ctx, withoutObservation, 0); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("unmeasured retry of a measured zero: %v", err)
	}
	changed := final
	changed.Text = "different reply"
	if _, err := writer.AppendEvent(ctx, changed, 0); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("changed replay: %v", err)
	}
	duplicate := final
	duplicate.ID = newID()
	if _, err := writer.AppendEvent(ctx, duplicate, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("duplicate call, turn and role: %v", err)
	}
	history, cursor, err := reader.WorkbenchHistory(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || cursor != 4 || len(history) != 2 || !reflect.DeepEqual(history[0], stored) || history[1].ID != next.ID {
		t.Fatalf("history and stream snapshot: %+v, cursor %d, %v", history, cursor, err)
	}
	first, err := writer.ListRunEvents(ctx, s.Owner, s.ID, 0, 2)
	if err != nil || len(first) != 2 {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	second, err := reader.ListRunEvents(ctx, s.Owner, s.ID, first[1].Seq, 2)
	if err != nil || len(second) != 2 {
		t.Fatalf("resumed page: %+v, %v", second, err)
	}
	for i, ev := range append(first, second...) {
		if ev.Seq != uint64(i+1) {
			t.Fatalf("expected contiguous SSE cursor at %d, got %+v", i+1, ev)
		}
		if i%2 == 0 {
			if ev.RunID != run.ID || ev.Type != "run.status" {
				t.Fatalf("run change: %+v", ev)
			}
			continue
		}
		canonical := history[i/2]
		var payload map[string]any
		want := map[string]any{"event_id": canonical.ID, "seq_no": float64(canonical.Seq), "call_id": canonical.Call.CallID, "turn_id": canonical.Call.TurnID, "role": string(canonical.Role), "modality": string(canonical.Modality)}
		if err := json.Unmarshal(ev.Data, &payload); err != nil || ev.RunID != "" || ev.Type != "session.call_turn" || !reflect.DeepEqual(payload, want) {
			t.Fatalf("call notification does not match canonical pointer: %+v, %v", ev, err)
		}
	}
	if extra, err := reader.ListRunEvents(ctx, s.Owner, s.ID, cursor, 2); err != nil || len(extra) != 0 {
		t.Fatalf("unexpected events after final cursor: %+v, %v", extra, err)
	}
	foreign := api.Scope{TenantID: "other-call-tenant", UserID: s.Owner.UserID}
	if _, err := reader.ListRunEvents(ctx, foreign, s.ID, 0, 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign stream: %v", err)
	}
	if _, head, err := reader.WorkbenchHistory(ctx, foreign, s.ID, 0, 10); !errors.Is(err, ErrNotFound) || head != 0 {
		t.Fatalf("foreign history: cursor %d, %v", head, err)
	}
	final.Owner = foreign
	if _, err := writer.AppendEvent(ctx, final, 2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign write: %v", err)
	}
}

func TestPostgresCallTimelineRollsBackRejectedNotification(t *testing.T) {
	writer, reader := isolatedDispatchPools(t)
	ctx := t.Context()
	s := timelinePrimary(t, writer)
	final := timelineFinal(s)
	// This check applies only inside this test's initially empty schema.
	if _, err := writer.db.ExecContext(ctx, "ALTER TABLE call_stream_events ADD CONSTRAINT fixture_unavailable CHECK (false)"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.AppendEvent(ctx, final, 0); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("expected failing journal append: %v", err)
	}
	history, cursor, err := reader.WorkbenchHistory(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(history) != 0 || cursor != 0 {
		t.Fatalf("partial canonical or journal commit: %+v, %d, %v", history, cursor, err)
	}
	if _, err := writer.db.ExecContext(ctx, "ALTER TABLE call_stream_events DROP CONSTRAINT fixture_unavailable"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.AppendEvent(ctx, final, 0); err != nil {
		t.Fatal(err)
	}
	history, cursor, err = reader.WorkbenchHistory(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(history) != 1 || history[0].Seq != 1 || cursor != 1 {
		t.Fatalf("uncertain write retry: %+v, %d, %v", history, cursor, err)
	}
}

func TestPostgresCallTimelineSnapshotWhileWriterPending(t *testing.T) {
	writer, reader := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s := timelinePrimary(t, writer)
	run, err := writer.CreateRun(ctx, Run{Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := writer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	locked, err := pgSession(ctx, tx, s.Owner, s.ID, " FOR UPDATE")
	if err != nil {
		t.Fatal(err)
	}
	final := timelineFinal(s)
	if _, err := pgAppendInTx(ctx, tx, locked, final, 0); err != nil {
		t.Fatal(err)
	}
	history, cursor, err := reader.WorkbenchHistory(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(history) != 0 || cursor != 1 {
		t.Fatalf("snapshot included a pending call: %+v, %d, %v", history, cursor, err)
	}
	journal, err := reader.ListRunEvents(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(journal) != 1 || journal[0].RunID != run.ID {
		t.Fatalf("journal before commit: %+v, %v", journal, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	resumed, err := reader.ListRunEvents(ctx, s.Owner, s.ID, cursor, 10)
	if err != nil || len(resumed) != 1 || resumed[0].Type != "session.call_turn" || resumed[0].Seq != cursor+1 {
		t.Fatalf("subscriber resumed from previous snapshot: %+v, %v", resumed, err)
	}
	history, head, err := reader.WorkbenchHistory(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(history) != 1 || history[0].ID != final.ID || head != resumed[0].Seq {
		t.Fatalf("snapshot after commit: %+v, %d, %v", history, head, err)
	}
}

func TestPostgresCallTimelineMigrationPreservesCursors(t *testing.T) {
	p, reader := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := timelinePrimary(t, p)
	migrate := func(direction string) {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "postgres", "migrations", "0003_call_and_eval_timelines."+direction+".sql"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.db.ExecContext(ctx, string(raw)); err != nil {
			t.Fatal(direction, err)
		}
	}
	// Insert exactly the columns written by a pre-timeline call writer.
	legacyAppend := func() string {
		t.Helper()
		id := newID()
		_, err := p.db.ExecContext(ctx, `WITH head AS (
			UPDATE sessions SET last_seq_no=last_seq_no+1 WHERE id=$1 RETURNING last_seq_no)
			INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content,call_id,call_turn_id)
			SELECT $2,$1,last_seq_no,'AUDIO_CALL','user','legacy final',$3,'turn-one' FROM head`, s.ID, id, newID())
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	migrate("down")
	before := legacyAppend()
	run, err := p.CreateRun(ctx, Run{Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	migrate("up")
	published := legacyAppend()
	seen, err := reader.ListRunEvents(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(seen) != 2 || seen[0].RunID != run.ID || seen[1].Type != "session.call_turn" || seen[1].Seq != 2 {
		t.Fatalf("mixed-version journal: %+v, %v", seen, err)
	}
	migrate("down")
	if _, err := reader.CancelRun(ctx, s.Owner, run.ID); err != nil {
		t.Fatal(err)
	}
	whileDowngraded := legacyAppend()
	history, err := p.History(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(history) != 3 || history[0].ID != before || history[1].ID != published || history[2].ID != whileDowngraded {
		t.Fatalf("canonical history while downgraded: %+v, %v", history, err)
	}
	migrate("up")
	postUpgrade := legacyAppend()
	recovered, err := p.ListRunEvents(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(recovered) != 4 || !reflect.DeepEqual(seen, recovered[:2]) || recovered[2].Seq != 3 || recovered[2].RunID != run.ID || recovered[3].Seq != 4 {
		t.Fatalf("journal after re-upgrade: %+v, %v", recovered, err)
	}
	var pointer struct {
		ID string `json:"event_id"`
	}
	if err := json.Unmarshal(recovered[3].Data, &pointer); err != nil || pointer.ID != postUpgrade {
		t.Fatalf("new notification after re-upgrade: %+v, %v", pointer, err)
	}
	history, cursor, err := reader.WorkbenchHistory(ctx, s.Owner, s.ID, 0, 10)
	if err != nil || len(history) != 4 || cursor != 4 || history[0].ID != before || history[1].ID != published || history[2].ID != whileDowngraded || history[3].ID != postUpgrade {
		t.Fatalf("canonical history and stream head after re-upgrade: %+v, %d, %v", history, cursor, err)
	}
}
