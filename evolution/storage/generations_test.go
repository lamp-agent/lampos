package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestPostgresFencesAndResumesCandidateGenerations(t *testing.T) {
	db := privateDatabase(t)
	repo, owner, ctx := NewPostgres(db), seedAgent(t, db), t.Context()
	policy := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxGenerations: 2}
	if _, err := repo.ConfigurePolicy(ctx, owner.scope, owner.agent, policy); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Trigger(ctx, owner.scope, owner.agent, "generations"); err != nil {
		t.Fatal(err)
	}
	lease, err := repo.Claim(ctx, "first-worker", time.Minute)
	if err != nil || lease == nil {
		t.Fatal(lease, err)
	}
	if err := repo.SaveEvidence(ctx, *lease, []json.RawMessage{json.RawMessage(`{"id":"training-case"}`)}); err != nil {
		t.Fatal(err)
	}
	proposals := func(generation int) []wire.Proposal {
		t.Helper()
		var out []wire.Proposal
		for i := 1; i <= 2; i++ {
			var blueprint map[string]any
			if err := json.Unmarshal(lease.Baseline, &blueprint); err != nil {
				t.Fatal(err)
			}
			prompt := fmt.Sprintf("Check item %d.", 2*generation+i)
			blueprint["system_prompt"] = blueprint["system_prompt"].(string) + "\n\n" + prompt
			raw, err := json.Marshal(blueprint)
			if err != nil {
				t.Fatal(err)
			}
			diff, _ := json.Marshal(map[string]string{"prompt_append": prompt})
			out = append(out, wire.Proposal{Blueprint: raw, MutationDiff: diff})
		}
		return out
	}
	first, err := repo.SaveProposals(ctx, *lease, "first diagnosis", proposals(0))
	if err != nil || len(first) != 2 || first[0].Version != 2 || first[1].Version != 3 {
		t.Fatal(first, err)
	}
	lease.Campaign.Candidates = first
	if _, err := repo.SaveProposals(ctx, *lease, "second diagnosis", proposals(1)); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("unscored generation allowed a successor: %v", err)
	}
	score := wire.Scorecard{Verdict: wire.Passed, SecurityBlockRate: 1, TargetedCandidate: 1, AnchorCandidate: 1, AnchorBaseline: 1, CandidateTokens: 20, CandidateP95LatencyMS: 5}
	for _, c := range first {
		if err := repo.Score(ctx, *lease, c.Version, score); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.Complete(ctx, *lease, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("completed before the second generation: %v", err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", lease.Campaign.ID); err != nil {
		t.Fatal(err)
	}
	successor, err := repo.Claim(ctx, "next-worker", time.Minute)
	if err != nil || successor == nil || len(successor.Campaign.Candidates) != 2 || successor.Campaign.Candidates[1].Score == nil {
		t.Fatal(successor, err)
	}
	if _, err := repo.SaveProposals(ctx, *lease, "expired diagnosis", proposals(1)); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("expired worker appended a generation: %v", err)
	}
	all, err := repo.SaveProposals(ctx, *successor, "second diagnosis", proposals(1))
	if err != nil || len(all) != 4 || all[2].Ordinal != 3 || all[3].Ordinal != 4 || all[3].Version != 5 || all[0].Score == nil {
		t.Fatal(all, err)
	}
	score.CandidateP95LatencyMS = 4
	if err := repo.Score(ctx, *successor, all[2].Version, score); err != nil {
		t.Fatal(err)
	}
	score.CandidateP95LatencyMS = 3
	if err := repo.Score(ctx, *successor, all[3].Version, score); err != nil {
		t.Fatal(err)
	}
	done, err := repo.Complete(ctx, *successor, all[3].Version)
	if err != nil || done.Status != wire.PendingApproval || done.Winner != all[3].Version {
		t.Fatal(done, err)
	}
}
