package scheduler

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
)

func TestContextModeNormalizeAndValidate(t *testing.T) {
	ctx := t.Context()
	store := &Store{}
	sessionID := "00000000-0000-0000-0000-000000000001"
	now := time.Now().UTC().Add(time.Hour)

	base := pulse.Spec{
		SessionID:   sessionID,
		AgentID:     api.DefaultAgentID,
		Kind:        pulse.EventStream,
		Instruction: "Watch order events.",
		OperationID: "watch-ctx",
	}

	// Empty and ISOLATED normalize to empty string so JSON omits context_mode.
	sEmpty := base
	if err := store.normalize(ctx, &sEmpty); err != nil || sEmpty.ContextMode != "" {
		t.Fatalf("empty normalize: err=%v mode=%q", err, sEmpty.ContextMode)
	}
	raw, _ := json.Marshal(sEmpty)
	if strings.Contains(string(raw), "context_mode") {
		t.Fatalf("default spec leaked context_mode: %s", raw)
	}
	sIso := base
	sIso.ContextMode = pulse.ContextIsolated
	if err := store.normalize(ctx, &sIso); err != nil || sIso.ContextMode != "" {
		t.Fatalf("isolated normalize: err=%v mode=%q", err, sIso.ContextMode)
	}

	// SESSION_MEMORY is accepted on EVENT_STREAM.
	sMem := base
	sMem.ContextMode = pulse.ContextSessionMemory
	if err := store.normalize(ctx, &sMem); err != nil || sMem.ContextMode != pulse.ContextSessionMemory {
		t.Fatalf("session memory normalize: err=%v mode=%q", err, sMem.ContextMode)
	}

	// Unknown context_mode rejected.
	sBad := base
	sBad.ContextMode = "GLOBAL_ALL"
	if err := store.normalize(ctx, &sBad); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("unknown context_mode err=%v, want ErrInvalid", err)
	}

	// SESSION_MEMORY rejected on CRON and ONE_SHOT_TIMER.
	sCron := pulse.Spec{
		SessionID:   sessionID,
		AgentID:     api.DefaultAgentID,
		Kind:        pulse.Cron,
		Cron:        "0 9 * * *",
		Instruction: "Daily digest.",
		ContextMode: pulse.ContextSessionMemory,
	}
	if err := store.normalize(ctx, &sCron); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("cron session memory err=%v, want ErrInvalid", err)
	}
	sOneShot := pulse.Spec{
		SessionID:   sessionID,
		AgentID:     api.DefaultAgentID,
		Kind:        pulse.OneShot,
		FireAt:      &now,
		Instruction: "Remind me.",
		ContextMode: pulse.ContextSessionMemory,
	}
	if err := store.normalize(ctx, &sOneShot); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("one-shot session memory err=%v, want ErrInvalid", err)
	}

	// Managed event trigger grant accepts empty and SESSION_MEMORY only.
	grant := triggerGrant{managed: true}
	if err := grant.validate(sEmpty); err != nil {
		t.Fatalf("managed empty context_mode rejected: %v", err)
	}
	if err := grant.validate(sMem); err != nil {
		t.Fatalf("managed SESSION_MEMORY rejected: %v", err)
	}
	if err := grant.validate(sBad); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("managed unknown context_mode err=%v, want ErrForbidden", err)
	}
}

func TestContextModePersistenceAndFire(t *testing.T) {
	ctx := t.Context()
	db, owner, sid := fixture(t)
	s := &Store{DB: db}

	spec := pulse.Spec{
		SessionID:    sid,
		AgentID:      api.DefaultAgentID,
		Kind:         pulse.EventStream,
		Instruction:  "Summarize matching orders.",
		OperationID:  "ctx-mem-stream",
		ContextMode:  pulse.ContextSessionMemory,
		MaxBatchSize: 1,
	}
	tr, err := s.Create(ctx, owner, spec)
	if err != nil {
		t.Fatal(err)
	}
	if tr.ContextMode != pulse.ContextSessionMemory || tr.Snapshot != nil {
		t.Fatalf("unexpected trigger after create: mode=%q snapshot=%+v", tr.ContextMode, tr.Snapshot)
	}

	// Confirm snapshot column remains NULL and run_overrides carries context_mode.
	var snapIsNull bool
	var ovMode string
	if err := db.QueryRowContext(ctx, `SELECT snapshot IS NULL, coalesce(run_overrides->>'context_mode','') FROM triggers WHERE id=$1`, tr.ID).Scan(&snapIsNull, &ovMode); err != nil {
		t.Fatal(err)
	}
	if !snapIsNull || ovMode != pulse.ContextSessionMemory {
		t.Fatalf("unexpected persisted row: snapshot_null=%v mode=%q", snapIsNull, ovMode)
	}

	// Get and List return context_mode without leaking snapshot.
	got, err := s.Get(ctx, owner, tr.ID)
	if err != nil || got.ContextMode != pulse.ContextSessionMemory || got.Snapshot != nil {
		t.Fatalf("Get mismatch: %+v err=%v", got, err)
	}
	rows, err := s.List(ctx, owner, pulse.Filter{SessionID: sid, AgentID: api.DefaultAgentID, Kind: pulse.EventStream})
	if err != nil || len(rows) != 1 || rows[0].ContextMode != pulse.ContextSessionMemory || rows[0].Snapshot != nil {
		t.Fatalf("List mismatch: %+v err=%v", rows, err)
	}

	// Ingest an event and confirm firing propagates ContextMode and keeps agent_runs.run_overrides clean.
	body := []byte(`{"external_event_id":"evt-1","payload":{"order":"42"}}`)
	if _, err := s.Ingest(ctx, owner, tr.ID, body, ""); err != nil {
		t.Fatal(err)
	}
	stats, err := (Pulse{DB: db}).Tick(ctx)
	if err != nil || stats.Fired != 1 {
		t.Fatalf("Tick failed: %+v err=%v", stats, err)
	}
	var rawInput []byte
	var runOv string
	if err := db.QueryRowContext(ctx, `SELECT r.input, r.run_overrides::text FROM agent_runs r JOIN trigger_firings f ON f.run_id=r.id WHERE f.trigger_id=$1`, tr.ID).Scan(&rawInput, &runOv); err != nil {
		t.Fatal(err)
	}
	var in scheduledInput
	if err := json.Unmarshal(rawInput, &in); err != nil || in.ContextMode != pulse.ContextSessionMemory || runOv != "{}" {
		t.Fatalf("unexpected fired run: input=%s run_overrides=%s err=%v", rawInput, runOv, err)
	}

	// Update back to ISOLATED clears context_mode cleanly.
	spec.ContextMode = pulse.ContextIsolated
	updated, err := s.Update(ctx, owner, tr.ID, tr.Revision, spec)
	if err != nil {
		t.Fatal(err)
	}
	if updated.ContextMode != "" || updated.Snapshot != nil {
		t.Fatalf("unexpected trigger after update to ISOLATED: %+v", updated)
	}
}
