package scheduler

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
)

func TestTriggerEditCannotReinterpretBufferedEvents(t *testing.T) {
	db, caller, sid := fixture(t)
	ctx := t.Context()
	s := Store{DB: db}
	tr, err := s.Create(ctx, caller, pulse.Spec{
		SessionID: sid, AgentID: "dot-default", Kind: pulse.EventStream, Instruction: "original", MaxBatchSize: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	event := []byte(`{"external_event_id":"one","trigger_revision":1,"payload":{"n":1}}`)
	if _, err := s.Ingest(ctx, caller, tr.ID, event, ""); err != nil {
		t.Fatal(err)
	}
	edited, rotated := tr.Spec, tr.Spec
	edited.Instruction = "new intent"
	rotated.HMACSecretRef = "other"
	for _, spec := range []pulse.Spec{edited, rotated} {
		if _, err := s.Update(ctx, caller, tr.ID, tr.Revision, spec); !errors.Is(err, pulse.ErrPendingEvents) || !errors.Is(err, api.ErrConflict) {
			t.Fatalf("edit of pending batch: %v", err)
		}
	}
	if stats, err := (Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatalf("pending batch lost: %+v %v", stats, err)
	}
	var raw []byte
	if err := db.QueryRowContext(ctx, `SELECT r.input FROM trigger_firings f JOIN agent_runs r ON r.id=f.run_id WHERE trigger_id=$1`, tr.ID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var input scheduledInput
	if json.Unmarshal(raw, &input) != nil || input.Text != tr.Instruction || len(input.Events) != 1 || input.Events[0].ExternalID != "one" {
		t.Fatalf("event fired under an incorrect instruction: %s", raw)
	}
	next, err := s.Update(ctx, caller, tr.ID, tr.Revision, edited)
	if err != nil || next.Revision != tr.Revision+1 {
		t.Fatalf("could not edit after consumption: %+v %v", next, err)
	}
	if _, err := s.Ingest(ctx, caller, tr.ID, event, ""); !errors.Is(err, pulse.ErrRevisionConflict) {
		t.Fatalf("old producer crossed edit: %v", err)
	}
	if _, err := s.Ingest(ctx, caller, tr.ID, []byte(`{"external_event_id":"two","trigger_revision":2,"payload":{"n":2}}`), ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Cancel(ctx, caller, next.ID, next.Revision); err != nil {
		t.Fatal(err)
	}
	if stats, err := (Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 0 {
		t.Fatalf("canceled batch executed: %+v %v", stats, err)
	}
	var discarded bool
	if err := db.QueryRowContext(ctx, `SELECT consumed_at IS NOT NULL AND payload IS NULL
		FROM trigger_event_buffer WHERE trigger_id=$1 AND external_event_id='two'`, tr.ID).Scan(&discarded); err != nil || !discarded {
		t.Fatalf("canceled event retained: %v", err)
	}
}
