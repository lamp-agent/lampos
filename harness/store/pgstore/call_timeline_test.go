package pgstore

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
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func timelinePrimary(t *testing.T, repo contracts.Repository) harness.Session {
	t.Helper()
	_, s, err := repo.EnsureDot(t.Context(), api.Scope{TenantID: "call-timeline", UserID: contracts.NewID()})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func timelineFinal(s harness.Session) harness.SessionEvent {
	latency := int64(94)
	return harness.SessionEvent{
		ID: contracts.NewID(), SessionID: s.ID, DotID: s.DotID, Owner: s.Owner,
		Role: api.Assistant, Modality: api.VideoCall, Text: "final spoken reply",
		Call:  &harness.CallTurn{CallID: contracts.NewID(), TurnID: "turn-one", TTFAMs: &latency},
		Media: []api.Attachment{{URI: "artifact://00000000-0000-8000-8000-000000000001", MIME: "image/jpeg"}},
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
	run, err := writer.CreateRun(ctx, contracts.Run{Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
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
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "deploy", "postgres", "migrations", "0003_call_and_eval_timelines."+direction+".sql"))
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
		id := contracts.NewID()
		_, err := p.db.ExecContext(ctx, `WITH head AS (
			UPDATE sessions SET last_seq_no=last_seq_no+1 WHERE id=$1 RETURNING last_seq_no)
			INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content,call_id,call_turn_id)
			SELECT $2,$1,last_seq_no,'AUDIO_CALL','user','legacy final',$3,'turn-one' FROM head`, s.ID, id, contracts.NewID())
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	migrate("down")
	before := legacyAppend()
	run, err := p.CreateRun(ctx, contracts.Run{Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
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
