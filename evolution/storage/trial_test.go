package storage

import (
	"errors"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestCreatorCanComparePinnedCompanionWithoutMovingPrimary(t *testing.T) {
	db := privateDatabase(t)
	ctx := t.Context()
	repo := NewPostgres(db)
	a := seedAgent(t, db)
	if _, err := db.Exec("UPDATE agent_definitions SET archetype='COMPANION' WHERE id=$1", a.agent); err != nil {
		t.Fatal(err)
	}
	var primary string
	if err := db.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'PRIMARY_DOT') RETURNING id", a.dot, a.agent).Scan(&primary); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE user_agent_bindings SET primary_session_id=$1 WHERE agent_id=$2 AND user_id=$3", primary, a.agent, a.user); err != nil {
		t.Fatal(err)
	}
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 2, CanaryTrafficPct: 1, MaxCanaryDays: 7}
	if _, err := repo.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	c := approveCohortFixture(t, db, repo, a, 2, "compare")
	other := api.Scope{TenantID: "other", UserID: a.scope.UserID}
	if _, err := repo.Decide(ctx, other, a.agent, c.ID, "start-trial"); !errors.Is(err, wire.ErrNotFound) {
		t.Fatal("outside owner scope", err)
	}
	for _, enabled := range []bool{false, true} {
		if _, err := db.Exec("UPDATE user_agent_bindings SET enabled=$1 WHERE user_id=$2 AND agent_id=$3", enabled, a.user, a.agent); err != nil {
			t.Fatal(err)
		}
		if !enabled {
			if _, err := repo.Decide(ctx, a.scope, a.agent, c.ID, "start-trial"); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("disabled binding", err)
			}
		}
	}
	var launched [3]wire.Campaign
	var errs [3]error
	var wg sync.WaitGroup
	for i := range launched {
		wg.Add(1)
		go func() {
			defer wg.Done()
			launched[i], errs[i] = repo.Decide(ctx, a.scope, a.agent, c.ID, "start-trial")
		}()
	}
	wg.Wait()
	pair := launched[0].Trial
	for i, got := range launched {
		if errs[i] != nil || got.Trial == nil || got.Trial.Deadline == nil || got.Trial.BaselineSessionID == "" || got.Trial.CandidateSessionID == "" || got.Trial.BaselineSessionID != pair.BaselineSessionID || got.Trial.CandidateSessionID != pair.CandidateSessionID || got.Trial.CandidateRuns != 0 || got.Trial.BaselineRuns != 0 {
			t.Fatalf("idempotent pair missing: %+v %v", got.Trial, errs[i])
		}
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM sessions WHERE dot_id=$1", a.dot).Scan(&count); err != nil || count != 4 {
		t.Fatal("unexpected sessions", count, err)
	}
	if err := db.QueryRow("SELECT count(*) FROM agent_runs").Scan(&count); err != nil || count != 0 {
		t.Fatal("synthetic run", count, err)
	}
	for id, want := range map[string]int{primary: 1, pair.BaselineSessionID: 1, pair.CandidateSessionID: 2} {
		var v int
		if err := db.QueryRow("SELECT evolution_version FROM sessions WHERE id=$1 AND dot_id=$2", id, a.dot).Scan(&v); err != nil || v != want {
			t.Fatal("wrong trial assignment", id, v, err)
		}
	}
	outcome(t, db, a, pair.BaselineSessionID, 1, false)
	outcome(t, db, a, pair.CandidateSessionID, 2, false)
	outcome(t, db, a, pair.CandidateSessionID, 2, false)
	if n, err := repo.Watch(ctx); err != nil || n != 0 {
		t.Fatal("premature promotion", n, err)
	}
	rows, err := repo.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Trial == nil || rows[0].Trial.Feedback != nil ||
		rows[0].Trial.CandidateSessionID != pair.CandidateSessionID || rows[0].Trial.BaselineRuns != 1 || rows[0].Trial.CandidateRuns != 2 {
		t.Fatalf("missing receipts %+v %v", rows, err)
	}
	outcome(t, db, a, pair.BaselineSessionID, 1, false)
	if n, err := repo.Watch(ctx); err != nil || n != 1 {
		t.Fatal("both arms satisfied", n, err)
	}
	rows, err = repo.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.Promoted || rows[0].Trial != nil {
		t.Fatal(rows, err)
	}
	if _, err := repo.Decide(ctx, a.scope, a.agent, c.ID, "start-trial"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale trial", err)
	}
	if err := db.QueryRow("SELECT evolution_version FROM sessions WHERE id=$1", primary).Scan(&count); err != nil || count != 1 {
		t.Fatal("primary was reassigned", count, err)
	}
}

func TestCreatorTrialDeadlineFencesMissingCohort(t *testing.T) {
	db := privateDatabase(t)
	ctx := t.Context()
	repo := NewPostgres(db)
	a := seedAgent(t, db)
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 1, CanaryTrafficPct: 99, MaxCanaryDays: 1}
	if _, err := repo.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	c := approveCohortFixture(t, db, repo, a, 2, "deadline")
	trial, err := repo.Decide(ctx, a.scope, a.agent, c.ID, "start-trial")
	if err != nil || trial.Trial == nil {
		t.Fatal(err)
	}
	outcome(t, db, a, trial.Trial.BaselineSessionID, 1, false)
	if _, err := db.Exec("UPDATE evolution_campaigns SET canary_started_at=clock_timestamp()-interval '25 hours' WHERE id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Decide(ctx, a.scope, a.agent, c.ID, "start-trial"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("late admission", err)
	}
	if _, err := db.Exec("UPDATE evolution_campaigns SET canary_started_at=clock_timestamp() WHERE id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE sessions SET status='ARCHIVED' WHERE id=$1", trial.Trial.CandidateSessionID); err != nil {
		t.Fatal(err)
	}
	rows, err := repo.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Trial == nil || !rows[0].Trial.Archived ||
		rows[0].Trial.CandidateSessionID != "" || rows[0].Trial.BaselineSessionID != "" || rows[0].Trial.BaselineRuns != 1 {
		t.Fatal("archived pair still exposed or evidence lost", rows, err)
	}
	if _, err := repo.Decide(ctx, a.scope, a.agent, c.ID, "start-trial"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("archived task recreated", err)
	}
	if _, err := db.Exec("UPDATE evolution_campaigns SET canary_started_at=clock_timestamp()-interval '25 hours' WHERE id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := repo.Watch(ctx); err != nil || n != 1 {
		t.Fatal("no timeout rollback", n, err)
	}
	rows, err = repo.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.RolledBack || rows[0].Reason == "" || rows[0].Trial != nil {
		t.Fatal(rows, err)
	}
	var revoked bool
	if err := db.QueryRow("SELECT rolled_back FROM agent_versions WHERE agent_id=$1 AND version=2", a.agent).Scan(&revoked); err != nil || !revoked {
		t.Fatal("candidate not revoked", err)
	}
}
