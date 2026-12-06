package storage

import (
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
)

func TestPostgresBrowserTokensUseOnlyCommittedPlanningBatches(t *testing.T) {
	db := privateDatabase(t)
	a := seedAgent(t, db)
	run := outcome(t, db, a, a.sid, 1, false)
	otherRun := outcome(t, db, a, a.sid, 1, false)
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	w := work{Tx: tx}
	var trace []browserflow.BrowserActionTrace
	var seq int
	// One committed assistant event is shared by every proposal in its
	// model turn. Repeated streaming usage frames are deliberately unrelated.
	batch := func(step, input, output int, calls ...string) {
		t.Helper()
		var event string
		if err := tx.QueryRowContext(t.Context(), `INSERT INTO session_events
			(id,session_id,seq_no,role,modality,input_tokens,output_tokens,cached_prompt_tokens)
			VALUES(gen_random_uuid(),$1,$2,'assistant','TOOL',$3,$4,$5) RETURNING id`,
			a.sid, step, input, output, input/2).Scan(&event); err != nil {
			t.Fatal(err)
		}
		for _, call := range calls {
			name := "computer_browser_click"
			if call == "unrelated" {
				name = "current_time"
			} else {
				trace = append(trace, browserflow.BrowserActionTrace{OperationID: api.ToolIdempotencyKey(run, step, call)})
			}
			seq++
			if _, err := tx.ExecContext(t.Context(), `INSERT INTO run_stream_events(session_id,seq_no,run_id,event_type,data)
				VALUES($1,$2,$3,'tool.call',jsonb_build_object('event_id',$4::text,'step',$5::int,'call_id',$6::text,'tool_name',$7::text))`,
				a.sid, seq, run, event, step, call, name); err != nil {
				t.Fatal(err)
			}
		}
	}
	batch(1, 1000, 50, "initial")
	batch(2, 100, 20, "first", "second")
	batch(3, 2000, 10, "mixed", "unrelated")
	batch(4, 70, 10, "last")
	if _, err := tx.ExecContext(t.Context(), `INSERT INTO run_stream_events(session_id,seq_no,run_id,event_type,data)
		SELECT $1,i,$2,'model.usage','{"step":4,"usage":{"InputTokens":9999,"OutputTokens":50}}'::jsonb
		FROM generate_series(100,101) i`, a.sid, run); err != nil {
		t.Fatal(err)
	}
	check := func(runID string, expected int64) {
		t.Helper()
		got, err := w.browserTokens(t.Context(), runID, a.sid, trace)
		if err != nil || got != expected {
			t.Fatalf("planning tokens = %d, want %d (%v)", got, expected, err)
		}
	}
	check(run, 200) // Only the second and fourth events, each counted once.
	check(otherRun, 0)
	missing := trace[1].OperationID
	trace[1].OperationID = api.ToolIdempotencyKey(otherRun, 2, "first")
	check(run, 0)
	trace[1].OperationID = missing
	batch(5, 0, 0, "unmeasured")
	check(run, 0)
}
