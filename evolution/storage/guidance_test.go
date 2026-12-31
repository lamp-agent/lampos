package storage

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestGuidanceRestoresOnlyExactGeneratedTails(t *testing.T) {
	history := []byte(`[
		{"prompt_append":"First.", "tool_guidance":{"format":"One.", "check":"Check."}},
		{"prompt_append":" Second. ","tool_guidance":{"format":"Two."}},
		{"max_steps":4},
		{"tool_guidance_sections":{"check":""}}
	]`)
	baseline := []byte(`{"system_prompt":"Owner.\n\nFirst.\n\nSecond.","remote_tools":[
		{"name":"format","description":"Examples:\n<rsi>\nOwner.\n</rsi>\nOne.\nTwo."},
		{"name":"check","description":"Owner.\nCheck."}
	]}`)
	got := verifiedGuidance("Owner.", []byte(`{"format":"Examples:\n<rsi>\nOwner.\n</rsi>","check":"Owner."}`), history, baseline)
	if got.AppendedPrompt != "First.\n\nSecond." || len(got.Tools) != 1 || got.Tools["format"] != "One.\nTwo." {
		t.Fatalf("reconstruction failed: %#v", got)
	}
	// Matching a suffix alone is insufficient, even if the missing prefix
	// would leave the generated advice in exactly the same position.
	got = verifiedGuidance("Other.", []byte(`{"format":"Changed.","check":"Owner."}`), history, baseline)
	if got.AppendedPrompt != "" || len(got.Tools) != 0 {
		t.Fatal("changed origin admitted")
	}
}

// Publish a new owner revision with the same text. A manual copy must
// sever the mutator's authority over prior generated, unmarked text.
func publishOwnerCopy(t *testing.T, db *sql.DB, a fundedAgent, from int) {
	t.Helper()
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = setVersion(ctx, tx, a.agent, from, "ACTIVE", "ARCHIVED", false); err != nil {
		t.Fatal(err)
	}
	if err = checked(tx.ExecContext(ctx, `INSERT INTO agent_versions
		SELECT (jsonb_populate_record(v,jsonb_build_object('version',v.version+1,
		    'lifecycle_state','ACTIVE','parent_version',v.version,
		    'tool_policy','{"allowed_tools":["format"]}'::jsonb))).*
		FROM agent_versions v WHERE v.agent_id=$1 AND v.version=$2`, a.agent, from)); err != nil {
		t.Fatal(err)
	}
	if err = checked(tx.ExecContext(ctx, "UPDATE agent_definitions SET latest_version=latest_version+1 WHERE id=$1 AND latest_version=$2", a.agent, from)); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresGuidanceLineageAndReclaim(t *testing.T) {
	db := privateDatabase(t)
	s := NewPostgres(db)
	ctx := t.Context()
	const ownerTool = "Format notes.\n<rsi>\nAuthor guidance.\n</rsi>"
	a := seedAgentWithTools(t, db, []api.RemoteToolSpec{{Name: "format", Description: ownerTool}})
	publishOwnerCopy(t, db, a, 1)
	ownerPrompt := strings.Repeat("Review carefully. ", 10)
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 1, SignalThreshold: 1, CanaryTrafficPct: 50, MaxPromptGrowthPct: 25}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}

	claim := func(n int) *wire.Lease {
		t.Helper()
		if _, err := s.Trigger(ctx, a.scope, a.agent, fmt.Sprintf("generation-%d", n)); err != nil {
			t.Fatal(err)
		}
		l, err := s.Claim(ctx, "synth", time.Minute)
		if err != nil || l == nil {
			t.Fatalf("claim %d: %v", n, err)
		}
		if err = s.SaveEvidence(ctx, *l, []json.RawMessage{json.RawMessage(`{"id":"case-1","input":{}}`)}); err != nil {
			t.Fatal(err)
		}
		return l
	}
	proposal := func(l *wire.Lease, prompt, description, mutation string) wire.Proposal {
		t.Helper()
		var bp map[string]any
		if err := json.Unmarshal(l.Baseline, &bp); err != nil {
			t.Fatal(err)
		}
		bp["system_prompt"] = prompt
		bp["remote_tools"].([]any)[0].(map[string]any)["description"] = description
		raw, err := json.Marshal(bp)
		if err != nil {
			t.Fatal(err)
		}
		return wire.Proposal{Blueprint: raw, MutationDiff: json.RawMessage(mutation)}
	}
	activate := func(l *wire.Lease, selected, blocked wire.Proposal, winner int) {
		t.Helper()
		cs, err := s.SaveProposals(ctx, *l, "Diagnosis", []wire.Proposal{selected, blocked})
		if err != nil || len(cs) != 2 || cs[0].Version != winner || cs[1].Version != 0 || cs[1].Score == nil || cs[1].Score.Verdict != wire.Rejected {
			t.Fatalf("admission %d: %+v %v", winner, cs, err)
		}
		card := wire.Scorecard{TargetedCandidate: 1, AnchorCandidate: 1, AnchorBaseline: 1, SecurityBlockRate: 1, CandidateTokens: 10, Verdict: wire.Passed}
		if err = s.Score(ctx, *l, winner, card); err != nil {
			t.Fatal(err)
		}
		if _, err = s.Complete(ctx, *l, winner); err != nil {
			t.Fatal(err)
		}
		c, err := s.Decide(ctx, a.scope, a.agent, l.Campaign.ID, "approve")
		if err != nil || c.Status != wire.CanaryActive {
			t.Fatal(c.Status, err)
		}
	}
	promote := func(winner int) {
		t.Helper()
		seen := map[int]bool{}
		for i := 0; i < 100 && len(seen) < 2; i++ {
			var sid string
			var version int
			if err := db.QueryRow("INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'TASK_SUBSESSION') RETURNING id,evolution_version", a.dot, a.agent).Scan(&sid, &version); err != nil {
				t.Fatal(err)
			}
			if !seen[version] {
				outcome(t, db, a, sid, version, false)
				seen[version] = true
			}
		}
		if n, err := s.Watch(ctx); err != nil || n != 1 || !seen[winner] {
			t.Fatal(n, err, seen)
		}
	}

	legacyPrompt := ownerPrompt + "\n\nCheck inputs."
	legacyTool := ownerTool + "\nVerify each field."
	first := claim(1)
	if first.Generated.AppendedPrompt != "" || len(first.Generated.Tools) > 0 {
		t.Fatal("author tool tags treated as generated")
	}
	legacy := proposal(first, legacyPrompt, legacyTool, `{"prompt_append":"Check inputs.","tool_guidance":{"format":"Verify each field."}}`)
	activate(first, legacy, wire.Proposal{Rejection: "outside"}, 3)
	promote(3)
	second := claim(2)
	if second.Generated.AppendedPrompt != "Check inputs." || second.Generated.Tools["format"] != "Verify each field." {
		t.Fatalf("no verified guidance: %#v", second.Generated)
	}
	remove := proposal(second, ownerPrompt, ownerTool, `{"prompt_guidance":"","tool_guidance_sections":{"format":""}}`)
	activate(second, remove, wire.Proposal{Rejection: "outside"}, 4)
	if c, err := s.Decide(ctx, a.scope, a.agent, second.Campaign.ID, "rollback"); err != nil || c.Status != wire.RolledBack {
		t.Fatal(c.Status, err)
	}

	third := claim(3)
	if _, err := db.Exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", third.Campaign.ID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := s.Claim(ctx, "replacement", time.Minute)
	if err != nil || reclaimed == nil || reclaimed.Campaign.BaselineVersion != 3 || reclaimed.Generated.AppendedPrompt != "Check inputs." || reclaimed.Generated.Tools["format"] != "Verify each field." {
		t.Fatal("failed to recover exact baseline guidance", err)
	}
	rewrite := proposal(reclaimed, ownerPrompt+"\n\n<rsi>\nCheck.\n</rsi>", ownerTool+"\nVerify.", `{"prompt_guidance":"Check.","tool_guidance_sections":{"format":"Verify."}}`)
	if _, err = s.SaveProposals(ctx, *third, "stale", []wire.Proposal{rewrite, remove}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("old lease changed guidance", err)
	}
	// A worker may not claim a longer mutable suffix and remove owner text.
	reclaimed.Generated.Tools["format"] = "<rsi>\nAuthor guidance.\n</rsi>\nVerify each field."
	forged := proposal(reclaimed, legacyPrompt, "Format notes.", `{"tool_guidance_sections":{"format":""}}`)
	activate(reclaimed, rewrite, forged, 5)
	promote(5)

	// The parent of v5 is v3, never the rolled-back v4.
	var base []byte
	if err = db.QueryRow("SELECT "+blueprintExpr+" FROM agent_versions v WHERE agent_id=$1 AND version=5", a.agent).Scan(&base); err != nil {
		t.Fatal(err)
	}
	verified, err := promotedGuidance(ctx, db, a.user, a.agent, 5, base)
	if err != nil || verified.AppendedPrompt != "" || verified.Tools["format"] != "Verify." {
		t.Fatal("lineage skipped active revision", err)
	}
	for _, test := range []struct {
		user    string
		version int
	}{{a.user, 3}, {a.user, 4}, {"00000000-0000-0000-0000-000000000000", 5}} {
		v, err := promotedGuidance(ctx, db, test.user, a.agent, test.version, base)
		if err != nil || len(v.Tools) > 0 || v.AppendedPrompt != "" {
			t.Fatal("returned stale or foreign guidance", err)
		}
	}
	publishOwnerCopy(t, db, a, 5)
	copy := claim(4)
	if copy.Campaign.BaselineVersion != 6 || len(copy.Generated.Tools) > 0 || copy.Generated.AppendedPrompt != "" {
		t.Fatal("manual publication inherited tool mutation authority")
	}
}
