package storage

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lib/pq"
)

func (f businessFixture) awaitSettlement(t *testing.T) *wire.CanaryTrial {
	t.Helper()
	ctx := t.Context()
	if n, err := f.storage.Watch(ctx); n != 0 || err != nil {
		t.Fatal("watch must not finalize with outstanding receipts", n, err)
	}
	cs, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(cs) != 1 || cs[0].Status != wire.CanaryActive || cs[0].Trial == nil {
		t.Fatal("missing active business trial", err)
	}
	trial := cs[0].Trial
	if trial.EnrollmentClosedAt == nil || trial.Deadline == nil || trial.Deadline.Sub(*trial.EnrollmentClosedAt) != 24*time.Hour {
		t.Fatal("expected a bounded settlement window", trial)
	}
	return trial
}

func TestBusinessCanaryDrainExpiry(t *testing.T) {
	f := readyBusinessCanary(t)
	pending := f.admitCandidate(t, "missing", true)
	first := f.awaitSettlement(t)
	f.submit(f.owner, "old", "outside", 1)
	f.tick()
	next := f.awaitSettlement(t)
	if !first.EnrollmentClosedAt.Equal(*next.EnrollmentClosedAt) || *first.Outcomes != *next.Outcomes {
		t.Fatal("new baseline work changed the frozen trial")
	}
	f.exec(`UPDATE evolution_campaigns SET enrollment_closed_at=clock_timestamp()-interval '25 hours'`)
	if n, err := f.storage.Watch(t.Context()); n != 1 || err != nil {
		t.Fatal("did not settle an expired canary", n, err)
	}
	cs, err := f.storage.List(t.Context(), f.a.scope, f.a.agent)
	if err != nil || len(cs) != 1 || cs[0].Status != wire.RolledBack {
		t.Fatal("expired canary was not rolled back", err)
	}
	repo := store.NewPostgres(f.db)
	if _, err := repo.CancelRun(api.WithInitiatingParticipant(t.Context(), f.actor), f.owner, pending.ID); err != nil {
		t.Fatal(err)
	}
	f.submit(f.owner, f.room("business"), "after-timeout", 1)
}

func TestBusinessCanaryDrainQueuedTurns(t *testing.T) {
	f := readyBusinessCanary(t)
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	reg := repo.AgentRegistry()
	front := f.admitCandidate(t, "running", true)
	waiting := f.admitCandidate(t, "queued", false)
	trial := f.awaitSettlement(t)
	if trial.Outcomes.Candidate.Pending != 2 {
		t.Fatal("lost an existing admission", trial.Outcomes)
	}
	checkVersions := func(executing, joining int) {
		t.Helper()
		s, err := repo.Get(ctx, f.owner, front.SessionID)
		if err != nil || s.AgentVersion != executing {
			t.Fatal("wrong foreground revision", s.AgentVersion, err)
		}
		snap, err := reg.ResolveSession(ctx, f.owner, f.a.agent, front.SessionID, executing)
		if err != nil || snap.Version.Version != executing {
			t.Fatal("registry disagrees with foreground revision", err)
		}
		next, err := reg.RouteBusinessTurn(ctx, f.owner, f.a.agent, front.SessionID)
		if err != nil || next.Version.Version != joining {
			t.Fatal("wrong new admission revision", next.Version.Version, err)
		}
	}
	checkVersions(2, 1)
	msg := store.ExternalMessage{
		Owner: f.owner, AgentID: f.a.agent, AppID: "business", UpsertSession: true,
		ExternalSessionKey: f.room("business"), ExternalMessageID: "new-request",
		Participant: f.actor, EffectiveVersion: 2, Text: "Fresh review",
	}
	if _, err := repo.Ingress(ctx, msg); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted a stale candidate grant after cutoff", err)
	}
	msg.EffectiveVersion = 1
	outside, err := repo.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	if ack, err := repo.Ingress(ctx, msg); err != nil || !ack.Duplicate || ack.RunID != outside.RunID {
		t.Fatal("lost business idempotency during settlement", err)
	}
	checkVersions(2, 1)
	if got := f.awaitSettlement(t); *got.Outcomes != *trial.Outcomes {
		t.Fatal("post-cutoff run joined the experiment")
	}
	// Simulate the SQL issued by an older binary, including a scheduler
	// trying to attach a new briefing to the closed campaign.
	_, err = f.db.ExecContext(ctx, `INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input,agent_version)
		SELECT gen_random_uuid(),user_id,tenant_subject,dot_id,session_id,mode,input,2 FROM agent_runs WHERE id=$1`, front.ID)
	var pgErr *pq.Error
	if !errors.As(err, &pgErr) || pgErr.Code != "40001" {
		t.Fatal("legacy candidate insert was not fenced", err)
	}
	res, err := f.db.ExecContext(ctx, `INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version,campaign_id)
		SELECT $1,'business',2,id FROM evolution_campaigns`, outside.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		t.Fatal("legacy scheduler added a review after closure", n, err)
	}

	claim := func(id string) *store.Run {
		t.Helper()
		r, err := repo.ClaimRun(ctx, "current", time.Minute)
		if err != nil || r == nil || r.ID != id {
			t.Fatal("missing run", id, err)
		}
		return r
	}
	complete := func(r store.Run, checkpoint string) {
		t.Helper()
		if _, err := repo.CommitRunStep(ctx, r, store.RunStep{Status: store.RunCompleted, Checkpoint: []byte(checkpoint)}); err != nil {
			t.Fatal(err)
		}
	}
	for i, run := range []store.Run{front, waiting} {
		if i == 1 {
			run = *claim(run.ID)
		}
		checkVersions(2, 1)
		complete(run, `{"agent_version":2,"ModelStep":1}`)
		if err := repo.RecordBusinessOutcome(ctx, f.owner, run.ID, api.BusinessOutcome{Outcome: "succeeded"}); err != nil {
			t.Fatal("pre-cutoff receipt rejected", err)
		}
	}
	checkVersions(1, 1)
	f.tick()
	f.checkCandidate(t, wire.BusinessOutcomeCohort{Succeeded: 3})

	// An old worker must fail both the initial claim and an expired lease
	// takeover. The current worker can recover the same baseline reservation.
	staleClaim := func() {
		t.Helper()
		_, err := f.db.ExecContext(ctx, `UPDATE agent_runs SET status='RUNNING',lease_epoch=lease_epoch+1,
			lease_owner='old',lease_expires_at=now()+interval '1 minute' WHERE id=$1`, outside.RunID)
		var pgErr *pq.Error
		if !errors.As(err, &pgErr) || pgErr.Constraint != "canary_baseline_claim" {
			t.Fatal("legacy worker could claim a displaced turn", err)
		}
	}
	staleClaim()
	r := claim(outside.RunID)
	checkVersions(1, 1)

	// Isolate the room transition. The public creator scenario exercises
	// promotion through the offline scorecard and the real watchdog.
	f.exec("UPDATE agent_versions SET lifecycle_state='ARCHIVED' WHERE agent_id=$1 AND version=1", f.a.agent)
	f.exec("UPDATE agent_versions SET lifecycle_state='ACTIVE' WHERE agent_id=$1 AND version=2", f.a.agent)
	f.exec("UPDATE agent_definitions SET latest_version=2 WHERE id=$1", f.a.agent)
	f.exec("UPDATE evolution_campaigns SET status='PROMOTED' WHERE agent_id=$1", f.a.agent)
	checkVersions(1, 2)
	f.exec("UPDATE agent_runs SET lease_expires_at=now()-interval '1 second' WHERE id=$1", r.ID)
	staleClaim()
	recovered := claim(r.ID)
	if recovered.LeaseEpoch <= r.LeaseEpoch {
		t.Fatal("takeover did not advance its lease")
	}
	checkVersions(1, 2)
	complete(*recovered, `{"agent_version":1,"ModelStep":1}`)
	checkVersions(2, 2)
}
