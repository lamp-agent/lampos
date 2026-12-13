package scheduler

import (
	"errors"
	"fmt"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/store"
)

// Exercise the signed Gateway -> Scheduler API and real queue. A discarded
// event and a canceled run have different receipts even after a restart.
func TestManagedEventStatus(t *testing.T) {
	ctx := t.Context()
	f := newManagedStreamFixture(t)
	c := f.caller
	client := gatewayClient(t, &Host{Control: &Store{DB: f.db}})
	spec := pulse.Spec{SessionID: f.room("DIRECT", "receipts", c), AgentID: managedFixtureAgent,
		Kind: pulse.EventStream, Instruction: "Brief me.", OperationID: "watch", MaxBatchSize: 2, CoalesceWindowMS: 3600000}
	tr, err := client.Create(ctx, c, spec)
	if err != nil {
		t.Fatal(err)
	}
	send := func(event string) {
		t.Helper()
		body := fmt.Sprintf(`{"external_event_id":%q,"trigger_revision":1,"payload":{}}`, event)
		if _, err := client.Ingest(ctx, c, tr.ID, []byte(body), ""); err != nil {
			t.Fatal(err)
		}
	}
	lookup := func(event string) pulse.EventStatus {
		t.Helper()
		status, err := client.EventStatus(ctx, c, tr.ID, pulse.EventStatusQuery{AgentID: spec.AgentID, ExternalEventID: event})
		if err != nil || !status.Valid() {
			t.Fatalf("%s: status=%+v err=%v", event, status, err)
		}
		return status
	}
	deny := func(caller pulse.Caller, agent, event string, want error) {
		t.Helper()
		for _, include := range []bool{false, true} {
			got, err := client.EventStatus(ctx, caller, tr.ID, pulse.EventStatusQuery{AgentID: agent, ExternalEventID: event, IncludeReview: include})
			if !errors.Is(err, want) || got != (pulse.EventStatus{}) {
				t.Fatalf("%s: include=%t status=%+v err=%v want=%v", event, include, got, err, want)
			}
		}
	}
	send("first")
	if got := lookup("first"); got != (pulse.EventStatus{Status: "BUFFERED"}) {
		t.Fatal(got)
	}
	send("second")
	if stats, err := (Pulse{DB: f.db}).Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatal(stats, err)
	}
	send("first")
	send("pending")
	client = gatewayClient(t, &Host{Control: &Store{DB: f.db}})
	batch := lookup("first")
	if batch.Status != "QUEUED" || batch.RunID == "" || batch.BatchSize != 2 || lookup("second") != batch {
		t.Fatalf("lost batch membership: %+v", batch)
	}
	if err := client.Cancel(ctx, c, tr.ID, tr.Revision); err != nil {
		t.Fatal(err)
	}
	if lookup("first") != batch || lookup("pending") != (pulse.EventStatus{Status: "CANCELED"}) {
		t.Fatal("subscription cancellation rewrote a dispatched batch or retained a pending receipt")
	}
	if _, err := store.NewPostgres(f.db).CancelTurn(ctx, c.Owner, batch.RunID, false); err != nil {
		t.Fatal(err)
	}
	batch.Status = "CANCELED"
	if got := lookup("second"); got != batch {
		t.Fatalf("canceled run lost its receipt: %+v", got)
	}
	deny(c, spec.AgentID, "unknown", pulse.ErrNotFound)
	deny(c, "another-agent", "first", pulse.ErrNotFound)
	deny(c, spec.AgentID, "", api.ErrInvalid)
	for _, change := range []func(*pulse.Caller){
		func(p *pulse.Caller) { p.Owner.TenantID = "app.other" },
		func(p *pulse.Caller) { p.Owner.UserID = "other" },
		func(p *pulse.Caller) { p.ActorID = "other" },
	} {
		other := c
		change(&other)
		deny(other, spec.AgentID, "first", pulse.ErrNotFound)
	}
	for _, change := range []func(*pulse.Caller){
		func(p *pulse.Caller) { p.AnalysisOnly = false },
		func(p *pulse.Caller) { p.ActorType = "SYSTEM" },
		func(p *pulse.Caller) { p.Fence = &pulse.LeaseFence{} },
	} {
		other := c
		change(&other)
		deny(other, spec.AgentID, "first", api.ErrForbidden)
	}

	// An unverified historical firing cannot be reported as a discard.
	f.exec(`UPDATE trigger_event_buffer SET run_id=NULL,batch_size=NULL WHERE trigger_id=$1 AND external_event_id='first'`, tr.ID)
	deny(c, spec.AgentID, "first", api.ErrUnavailable)
	f.exec(`UPDATE sessions SET active_head_seq_no=0 WHERE id=$1`, spec.SessionID)
	deny(c, spec.AgentID, "second", pulse.ErrNotFound)
	f.exec(`UPDATE sessions SET active_head_seq_no=NULL WHERE id=$1`, spec.SessionID)
	f.exec(`UPDATE tenant_apps SET status='DISABLED' WHERE id='orders'`)
	deny(c, spec.AgentID, "second", pulse.ErrNotFound)
}

// Exercise the real Scheduler RPC and Runtime vote on the same batch.
// Corrupt only the test evidence to verify that neither half guesses.
func TestManagedEventStatusReviewEvidence(t *testing.T) {
	ctx := t.Context()
	f := managedStreamApp(t, true)
	c := f.caller
	client := gatewayClient(t, &Host{Control: &Store{DB: f.db}})
	spec := pulse.Spec{SessionID: f.room("DIRECT", "review", c), AgentID: managedFixtureAgent,
		Kind: pulse.EventStream, Instruction: "Brief me.", OperationID: "review", MaxBatchSize: 1}
	tr, err := client.Create(ctx, c, spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Ingest(ctx, c, tr.ID, []byte(`{"external_event_id":"shipment","trigger_revision":1,"payload":{}}`), ""); err != nil {
		t.Fatal(err)
	}
	if stats, err := (Pulse{DB: f.db}).Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatal(stats, err)
	}
	q := pulse.EventStatusQuery{AgentID: spec.AgentID, ExternalEventID: "shipment", IncludeReview: true}
	lookup := func(state string, want error) pulse.EventStatus {
		t.Helper()
		got, err := client.EventStatus(ctx, c, tr.ID, q)
		if !errors.Is(err, want) || got.ReviewState != state || want != nil && got != (pulse.EventStatus{}) {
			t.Fatalf("got %+v, %v want %q, %v", got, err, state, want)
		}
		return got
	}
	batch := lookup("", nil)
	if batch.Status != "QUEUED" || batch.RunID == "" {
		t.Fatal(batch)
	}
	run := batch.RunID
	f.exec(`UPDATE agent_runs SET status='COMPLETED_SUPPRESSED',agent_version=1,checkpoint_step=1,
		checkpoint='{"agent_version":1,"checkpoint_version":2}' WHERE id=$1`, run)
	lookup(pulse.ReviewIneligible, nil)
	f.exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","signal_threshold":2,"allowed_targets":["PROMPT"]}' WHERE id=$1`, spec.AgentID)
	lookup(pulse.ReviewIneligible, nil) // Opt-in alone cannot enroll historical batches.
	f.exec(`INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version) VALUES($1,'orders',1)`, run)
	lookup(pulse.ReviewOpen, nil)
	repo := store.NewPostgres(f.db)
	as := api.WithInitiatingParticipant(ctx, api.Participant{ActorID: c.ActorID, ActorType: "HUMAN"})
	vote := func(expected string, want error) {
		t.Helper()
		if err := repo.ReviewBriefing(as, c.Owner, run, api.BriefingReview{Expected: expected}); !errors.Is(err, want) {
			t.Fatalf("vote got %v want %v", err, want)
		}
	}
	f.exec(`UPDATE agent_runs SET checkpoint='{"agent_version":2,"checkpoint_version":2}' WHERE id=$1`, run)
	lookup("", api.ErrUnavailable)
	vote("publish", api.ErrConflict)
	f.exec(`UPDATE agent_runs SET status='COMPLETED',checkpoint='{"agent_version":1,"checkpoint_version":2}' WHERE id=$1`, run)
	lookup("", api.ErrUnavailable) // No corresponding canonical publication.
	vote("publish", api.ErrConflict)
	q.IncludeReview = false
	if legacy := lookup("", nil); legacy.RunID != run || legacy.Status != "COMPLETED" {
		t.Fatal(legacy)
	}
	q.IncludeReview = true
	f.exec(`UPDATE agent_runs SET status='COMPLETED_SUPPRESSED' WHERE id=$1`, run)
	lookup(pulse.ReviewOpen, nil)
	// Closing consent between display and submit must still veto the write.
	f.exec(`UPDATE agent_definitions SET evolution_policy=jsonb_set(evolution_policy,'{enabled}','false') WHERE id=$1`, spec.AgentID)
	lookup(pulse.ReviewIneligible, nil)
	vote("publish", api.ErrForbidden)
	f.exec(`UPDATE agent_definitions SET evolution_policy=jsonb_set(evolution_policy,'{enabled}','true') WHERE id=$1`, spec.AgentID)
	vote("publish", nil)
	lookup(pulse.ReviewRecorded, nil)
	vote("publish", nil)
	vote("suppress", api.ErrConflict)
	other := c
	other.ActorID = "not-the-subscriber"
	if got, err := client.EventStatus(ctx, other, tr.ID, q); !errors.Is(err, pulse.ErrNotFound) || got != (pulse.EventStatus{}) {
		t.Fatalf("unexpected receipt: %+v %v", got, err)
	}
}
