package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

func historyFixture(index int) wire.Campaign {
	arm := func(n int) *wire.HistoryArm {
		return &wire.HistoryArm{Passed: n, Tokens: int64(40 + n), P95MS: 12 + float64(n)}
	}
	pair := func(before, after int) *wire.HistoryPair {
		return &wire.HistoryPair{Cases: 3, K: 3, Baseline: arm(before), Candidate: arm(after)}
	}
	return wire.Campaign{AgentID: "review", ID: fmt.Sprintf("20000000-0000-0000-0000-%012d", index), Status: wire.Rejected,
		CreatedAt: time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC), BaselineVersion: 1,
		Diagnosis: "private-prompt", Reason: "private-error", CaseIDs: []string{"private-case"},
		History: &wire.CampaignHistory{Candidates: []wire.CandidateHistory{
			{Ordinal: 1, Version: 2, Verdict: wire.Rejected, Training: pair(1, 3), Holdout: pair(3, 1), Anchor: pair(2, 2)},
			{Ordinal: 2, Verdict: wire.Rejected},
		}}}
}

func TestEvolutionHistoryFullPagesAndPrivacy(t *testing.T) {
	const cursor = "20000000-0000-0000-0000-000000000002"
	t.Setenv("LAMP_EVAL_TOKEN", "private-token")
	serve := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/v1/agent-api/agents/review/evolution/campaigns" ||
			r.Header.Get("Authorization") != "Bearer private-token" || r.URL.Query().Get("history_days") != "30" {
			t.Error("unauthorized or mutating history request")
		}
		var rows []wire.Campaign
		switch r.URL.Query().Get("before") {
		case "":
			for i := 101; i > 1; i-- {
				rows = append(rows, historyFixture(i))
			}
		case cursor:
			row := historyFixture(1)
			row.Reason = "no_candidate_passed"
			rows = append(rows, row)
		default:
			t.Error("wrong cursor")
		}
		_ = json.NewEncoder(w).Encode(rows)
	}))
	defer serve.Close()
	var out bytes.Buffer
	err := evolutionCommand(t.Context(), []string{"history", "--gateway", serve.URL, "--agent-id", "review"}, &out, io.Discard)
	var got historyReport
	if err != nil || json.Unmarshal(out.Bytes(), &got) != nil || got.CampaignCount != 101 || got.ProposalCount != 202 ||
		got.Training.Improved != 101 || got.Training.Missing != 101 || got.Holdout.Regressed != 101 || got.Anchor.Unchanged != 101 {
		t.Fatal("partial or winner-only history", err)
	}
	if reason := got.Campaigns[0].Reason; reason == nil || *reason != "no_candidate_passed" || got.Campaigns[1].Reason != nil {
		t.Fatal("decision codes lost or inferred from another page")
	}
	e := got.Campaigns[0].Candidates[0]
	if *e.Holdout.PassedDelta != -2 || *e.Holdout.TokenDelta != -2 || *e.Holdout.P95DeltaMS != -2 {
		t.Fatal("wrong paired differences")
	}
	for _, secret := range []string{cursor, "private-", "case_ids", "campaign_id", "prompt"} {
		if strings.Contains(out.String(), secret) {
			t.Fatal("history leaked private metadata")
		}
	}
}

func TestEvolutionHistoryOfflineDoesNotInferMissingOutcomes(t *testing.T) {
	t.Setenv("LAMP_EVAL_TOKEN", "")
	path := filepath.Join(t.TempDir(), "creator.json")
	within, older := historyFixture(1), historyFixture(2)
	older.CreatedAt = older.CreatedAt.Add(-31 * 24 * time.Hour)
	within.Status = wire.RolledBack
	within.History.Candidates[0].Holdout = &wire.HistoryPair{Cases: 1, K: 3}
	export := func() {
		raw, err := json.Marshal([]wire.Campaign{within, older})
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	export()
	args := []string{"history", "--agent-id", "review", "--days", "30", "--file", path, "--as-of", "2026-02-02T00:00:00Z"}
	var out bytes.Buffer
	if err := evolutionCommand(t.Context(), args, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	var got historyReport
	if json.Unmarshal(out.Bytes(), &got) != nil || got.CampaignCount != 1 || got.Holdout.Withheld != 1 ||
		got.Campaigns[0].Business != nil || got.Campaigns[0].ManualRollback != nil || got.Campaigns[0].Reason != nil ||
		!strings.Contains(out.String(), `"reason":null`) || strings.Contains(out.String(), "private-") ||
		got.Campaigns[0].Candidates[0].Holdout.PassedDelta != nil || got.Campaigns[0].Candidates[1].Version != nil {
		t.Fatal("missing observations became zero measurements")
	}
	within.Reason = "canary_expired"
	export()
	out.Reset()
	if err := evolutionCommand(t.Context(), args, &out, io.Discard); err != nil || !strings.Contains(out.String(), `"reason":"canary_expired"`) {
		t.Fatal("exported decision missing", err)
	}
	for _, invalid := range []func(){
		func() { within.AgentID = "other" },
		func() { within = historyFixture(1); within.Status = wire.CanaryActive },
		func() { within = historyFixture(1); within.History.Candidates[0].Holdout.Cases = 1 },
		func() { within = historyFixture(1); within.History.Candidates[0].Training.Candidate = nil },
		func() { within = historyFixture(1); within.History.Candidates[0].Verdict = "private text" },
	} {
		invalid()
		export()
		out.Reset()
		if err := evolutionCommand(t.Context(), args, &out, io.Discard); err == nil || out.Len() != 0 {
			t.Fatal("unsafe export disclosed")
		}
	}
}
