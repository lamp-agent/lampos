package pgstore

import (
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestPostgresPruneArchivedStreams(t *testing.T) {
	writer, reader := isolatedDispatchPools(t)
	ctx := t.Context()
	seed := func(terminal bool) (harness.Session, contracts.Run) {
		t.Helper()
		s := timelinePrimary(t, writer)
		r, err := writer.CreateRun(ctx, contracts.Run{Owner: s.Owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.AppendEvent(ctx, timelineFinal(s), 0); err != nil {
			t.Fatal(err)
		}
		if terminal {
			if _, err := writer.CancelRun(ctx, s.Owner, r.ID); err != nil {
				t.Fatal(err)
			}
		}
		tx, err := writer.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		for _, kind := range []string{"assistant.thinking.delta", "text.delta", "tool.result"} {
			if err := pgRunEvent(ctx, tx, r, contracts.RunEvent{Type: kind}); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return s, r
	}
	done, terminal := seed(true)
	active, _ := seed(false)
	erasing, _ := seed(true)

	prune := func(cutoff string, limit, want int) {
		t.Helper()
		var n int
		if err := reader.db.QueryRowContext(ctx, `SELECT lamp_prune_archived_streams($1,$2)`, cutoff, limit).Scan(&n); err != nil || n != want {
			t.Fatalf("prune(%s,%d) = %d, %v; want %d", cutoff, limit, n, err, want)
		}
	}
	mark := func() {
		t.Helper()
		if _, err := reader.db.ExecContext(ctx, `UPDATE stream_archive_watermarks
			SET archived_before_at=clock_timestamp(),archive_snapshot=pg_current_snapshot()`); err != nil {
			t.Fatal(err)
		}
	}
	prune("infinity", 100, 0)
	for _, invalid := range []any{nil, 0, 10001} {
		if _, err := reader.db.ExecContext(ctx, `SELECT lamp_prune_archived_streams(now(),$1)`, invalid); err == nil {
			t.Fatalf("accepted invalid batch limit %v", invalid)
		}
	}

	late, err := writer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer late.Rollback()
	if err := pgRunEvent(ctx, late, terminal, contracts.RunEvent{Type: "assistant.thinking.delta"}); err != nil {
		t.Fatal(err)
	}
	mark() // This export cannot see the in-flight insertion, even with an older recorded_at.
	if err := late.Commit(); err != nil {
		t.Fatal(err)
	}
	prune("-infinity", 100, 0)

	// An admitted fence locks the owner before marking it erasing. The
	// maintenance worker must skip both sides of that transition.
	fence, err := writer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fence.Rollback()
	if _, err := fence.ExecContext(ctx, `SELECT FROM users WHERE id=(SELECT user_id FROM dots WHERE id=$1) FOR UPDATE`, erasing.DotID); err != nil {
		t.Fatal(err)
	}
	admission, err := writer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer admission.Rollback()
	if _, err := admission.ExecContext(ctx, `SELECT FROM sessions WHERE id=$1 FOR KEY SHARE`, done.ID); err != nil {
		t.Fatal(err)
	}
	prune("infinity", 1, 1)
	prune("infinity", 100, 0)
	if err := admission.Commit(); err != nil {
		t.Fatal(err)
	}
	prune("infinity", 1, 1)
	prune("infinity", 100, 0)
	if _, err := fence.ExecContext(ctx, `UPDATE users SET erasing=true WHERE id=(SELECT user_id FROM dots WHERE id=$1)`, erasing.DotID); err != nil {
		t.Fatal(err)
	}
	if err := fence.Commit(); err != nil {
		t.Fatal(err)
	}
	rollup := func(s harness.Session, deltas, calls int) {
		t.Helper()
		var gotDelta, gotCall, text, receipts int
		if err := reader.db.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM run_stream_events WHERE session_id=$1 AND event_type='assistant.thinking.delta'),
			(SELECT count(*) FROM call_stream_events WHERE session_id=$1),
			(SELECT count(*) FROM run_stream_events WHERE session_id=$1 AND event_type='text.delta'),
			(SELECT count(*) FROM run_stream_events WHERE session_id=$1 AND event_type='tool.result')`, s.ID).
			Scan(&gotDelta, &gotCall, &text, &receipts); err != nil || gotDelta != deltas || gotCall != calls || text != 1 || receipts != 1 {
			t.Fatalf("thinking=%d call=%d text=%d receipt=%d err=%v", gotDelta, gotCall, text, receipts, err)
		}
	}
	rollup(done, 1, 0)
	rollup(active, 1, 1)
	rollup(erasing, 1, 1)
	history, head, err := reader.WorkbenchHistory(ctx, done.Owner, done.ID, 0, 10)
	if err != nil || len(history) != 1 || head != 7 {
		t.Fatalf("canonical history=%d stream head=%d err=%v", len(history), head, err)
	}
	mark()
	prune("infinity", 100, 1)
	prune("infinity", 100, 0)
	rollup(done, 0, 0)
	rollup(erasing, 1, 1)
	var removed int
	if err := reader.db.QueryRowContext(ctx, `SELECT sum(pruned_rows) FROM stream_archive_watermarks WHERE last_pruned_at IS NOT NULL`).Scan(&removed); err != nil || removed != 3 {
		t.Fatalf("recorded removals=%d, err=%v", removed, err)
	}
	var exact bool
	if err := reader.db.QueryRowContext(ctx, `SELECT bit_count(pruned)=2 AND get_bit(pruned,3)=1 AND get_bit(pruned,6)=1
		FROM stream_archive_cursor_blocks WHERE session_id=$1 AND block_no=0`, done.ID).Scan(&exact); err != nil || !exact {
		t.Fatalf("archived cursor receipts do not match both batches: %v", err)
	}
	stale, err := writer.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Rollback()
	if _, err := stale.ExecContext(ctx, `SELECT lamp_prune_archived_streams(now(),1)`); err == nil {
		t.Fatal("pruning accepted a snapshot that cannot recheck concurrent admission")
	}
}
