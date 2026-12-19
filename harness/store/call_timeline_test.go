package store

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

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
