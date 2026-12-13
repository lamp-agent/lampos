package scheduler

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// A vote may arrive before execution, or after a newer blueprint was published.
// The immutable signal, outcome and automatic campaign must agree on the run.
func TestPersonalFeedbackFollowsRunVersion(t *testing.T) {
	db, caller, _ := fixture(t)
	repo := store.NewPostgres(db)
	owner := caller.Owner
	for _, tc := range []struct {
		name         string
		late, legacy bool
		want         int
	}{
		{"early", false, false, 2},
		{"late", true, false, 1},
		{"legacy-checkpoint", false, true, 2},
		{"legacy-unknown", true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			tick := func() {
				t.Helper()
				_, err := (Pulse{DB: db}).Tick(ctx)
				check(err)
			}
			agent := "version-" + tc.name
			catalog := repo.AgentRegistry()
			_, err := catalog.Create(ctx, owner, registry.Definition{ID: agent, Archetype: registry.Companion, Visibility: registry.Private}, registry.Version{SystemPrompt: "First revision."})
			check(err)
			_, err = db.ExecContext(ctx, `UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","allowed_targets":["PROMPT"],"signal_threshold":1}' WHERE id=$1`, agent)
			check(err)
			room, err := repo.OpenAgentSession(ctx, owner, agent, "")
			check(err)
			run, err := repo.CreateRun(ctx, store.Run{Owner: owner, SessionID: room.ID, Input: json.RawMessage(`{}`)})
			check(err)
			publish := func() {
				t.Helper()
				_, err := catalog.Publish(ctx, owner, agent, registry.Version{SystemPrompt: "Second revision."}, 1)
				check(err)
			}
			vote := func() {
				t.Helper()
				check(repo.RecordNegativeFeedbackWithReason(ctx, owner, run.ID, api.FeedbackSlowResponse))
				check(repo.RecordNegativeFeedback(ctx, owner, run.ID))
			}
			step := store.RunStep{Status: store.RunCompleted, Checkpoint: json.RawMessage(`{"agent_version":2,"ModelStep":1}`)}
			if tc.late {
				// Failure before a first checkpoint retains the admitted revision.
				step = store.RunStep{Status: store.RunFailed}
			} else {
				vote()
				publish()
			}
			claim, err := repo.ClaimRun(ctx, "runtime", time.Minute)
			if err != nil || claim == nil || claim.ID != run.ID {
				t.Fatalf("claim: %v, %v", claim, err)
			}
			_, err = repo.CommitRunStep(ctx, *claim, step)
			check(err)
			if tc.legacy {
				// Migration 0021 gave preexisting runs a zero version.
				_, err := db.ExecContext(ctx, `UPDATE agent_runs SET agent_version=0 WHERE id=$1`, run.ID)
				check(err)
			}
			if tc.late {
				tick()
				publish()
				vote()
			}
			tick()
			tick()
			var signal, outcome, campaign, pending int
			check(db.QueryRowContext(ctx, `SELECT
				coalesce((SELECT agent_version FROM friction_signals WHERE run_id=$1 AND kind='EXPLICIT_NEGATIVE_FEEDBACK'),0),
				coalesce((SELECT agent_version FROM evolution_run_outcomes WHERE run_id=$1 AND had_friction),0),
				coalesce((SELECT baseline_version FROM evolution_campaigns WHERE agent_id=$2),0),
				(SELECT count(*) FROM evolution_observation_inbox WHERE run_id=$1)`, run.ID, agent).Scan(&signal, &outcome, &campaign, &pending))
			wantCampaign := 0
			if tc.want == 2 {
				wantCampaign = 2
			}
			if signal != tc.want || outcome != tc.want || campaign != wantCampaign || pending != 0 {
				t.Fatalf("signal v%d, outcome v%d, campaign v%d, pending %d; want v%d, v%d, v%d, 0", signal, outcome, campaign, pending, tc.want, tc.want, wantCampaign)
			}
		})
	}
}
