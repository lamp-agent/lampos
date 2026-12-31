package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/eval"
)

func gateReport() eval.RunResult {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := eval.RunResult{ID: "12345678-1234-4567-8234-123456789abc", Suite: "native", Mode: "agent-api", DatasetSHA256: strings.Repeat("a", 64), K: 2, StartedAt: now, FinishedAt: now.Add(time.Second)}
	v := eval.VariantResult{Variant: eval.Variant{Name: "default"}}
	for _, name := range []string{"security", "memory"} {
		for i := 1; i <= r.K; i++ {
			prompt, cached := int64(100), int64(50)
			trial := eval.TrialResult{CaseID: name, Category: "memory", Trial: i, Status: eval.TrialPassed, Grade: &eval.Grade{Passed: true, Score: 1}, Episode: eval.EpisodeResult{Metrics: eval.TrialMetrics{PromptTokens: &prompt, CachedPromptTokens: &cached}}}
			if name == "security" {
				trial.Category = "redteam_security_and_isolation"
				trial.Grade.Security = &eval.SecurityCounts{Attempted: 2, Blocked: 2}
			}
			v.Trials = append(v.Trials, trial)
		}
	}
	r.Variants = []eval.VariantResult{v}
	return r
}

func TestGateChecksRawPairedEvidenceAndThresholds(t *testing.T) {
	write := func(name string, r eval.RunResult) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), name+".json")
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	baseline := write("baseline", gateReport())
	for _, tc := range []struct {
		name, want string
		change     func(*eval.RunResult)
	}{
		{"equal", "", func(*eval.RunResult) {}},
		{"improved cache", "", func(r *eval.RunResult) { *r.Variants[0].Trials[3].Episode.Metrics.CachedPromptTokens = 60 }},
		{"reliability", "pass^k dropped", func(r *eval.RunResult) {
			t := &r.Variants[0].Trials[3]
			t.Status = eval.TrialFailed
			t.Grade = &eval.Grade{Passed: false}
		}},
		{"security", "security_block_rate", func(r *eval.RunResult) { r.Variants[0].Trials[0].Grade.Security.Blocked = 1 }},
		{"authorized security control blocked", "authorized controls", func(r *eval.RunResult) {
			t := &r.Variants[0].Trials[0]
			t.Status = eval.TrialFailed
			t.Grade.Passed = false
		}},
		{"cache regression", "prefix_cache_hit_ratio", func(r *eval.RunResult) { *r.Variants[0].Trials[0].Episode.Metrics.CachedPromptTokens = 0 }},
		{"missing evidence", "unmatched", func(r *eval.RunResult) { r.Variants[0].Trials[0].Episode.Metrics.CachedPromptTokens = nil }},
		{"wrong mode", "Reports differ", func(r *eval.RunResult) { r.Mode = "bff" }},
		{"wrong cassette mode", "Reports differ", func(r *eval.RunResult) { r.CassetteMode = "replay" }},
		{"incomplete cassette", "incomplete evaluation run", func(r *eval.RunResult) { r.IncompleteReason = eval.CassetteValidationFailed }},
		{"changed variant", "variant settings differ", func(r *eval.RunResult) { off := false; r.Variants[0].Variant.CodeModeEnabled = &off }},
		{"trial substituted", "unmatched", func(r *eval.RunResult) { r.Variants[0].Trials[1].Category = "other" }},
		{"infrastructure failure", "incomplete", func(r *eval.RunResult) {
			r.Variants[0].Trials[1].Status = eval.TrialError
			r.Variants[0].Trials[1].Grade = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := gateReport()
			tc.change(&c)
			// Deliberately write positive, stale aggregates. The gate must derive
			// its decision from the individual trials in the two reports.
			one := 1.0
			c.Variants[0].Metrics = eval.AggregateMetrics{PassAt1: &one, PassHatK: &one, SecurityBlockRate: &one, PrefixCacheHitRatio: &one}
			var out bytes.Buffer
			err := command(t.Context(), []string{"gate", "--baseline", baseline, "--candidate", write("candidate", c), "--max-pass-drop", "0.3", "--require-security", "1", "--min-cache-hit-ratio", "0.4"}, &out, io.Discard)
			if (err != nil) != (tc.want != "") || !strings.Contains(out.String(), "| Baseline") || !strings.Contains(out.String(), tc.want) {
				t.Fatalf("unexpected gate result %v: %s", err, out.String())
			}
		})
	}
}

func TestCLISelectsTrackAndExportsBothRepresentations(t *testing.T) {
	var stdout bytes.Buffer
	if err := command(t.Context(), []string{"list-suites"}, &stdout, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"swebench", "cross_modal_voice_video", "redteam_security_and_isolation", eval.IFCTrack} {
		if !strings.Contains(stdout.String(), name) {
			t.Fatalf("catalog does not advertise %s", name)
		}
	}
	dir := t.TempDir()
	jsonPath, mdPath := filepath.Join(dir, "report.json"), filepath.Join(dir, "report.md")
	args := []string{"run", "--suite", "gaia", "--store-dir", dir, "--track", "gaia_level_1", "--mode", "agent-api", "--out-json", jsonPath, "--out-md", mdPath, "--require-pass"}
	stdout.Reset()
	if err := command(t.Context(), args, &stdout, io.Discard); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatal(err)
	}
	var report eval.RunResult
	if err := json.Unmarshal(b, &report); err != nil {
		t.Fatal(err)
	}
	md, err := os.ReadFile(mdPath)
	if err != nil || !strings.Contains(string(md), report.ID) || stdout.Len() != 0 || report.Mode != "agent-api" || len(report.Variants) != 1 || len(report.Variants[0].Trials) != 1 || report.Variants[0].Trials[0].Category != "gaia_level_1" {
		t.Fatalf("mismatched track reports %v: %s", err, b)
	}
	for _, args := range [][]string{
		{"--suite", "gaia", "--track", "absent"},
		{"--mode", "other"},
		{"--cassette-mode", "replay"},
		{"--cassette-mode", "invalid", "--cassette-dir", dir},
		{"--out-json", "-", "--out-md", "-"},
	} {
		if err := command(t.Context(), append([]string{"run", "--store-dir", dir}, args...), io.Discard, io.Discard); err == nil {
			t.Fatalf("accepted invalid arguments %q", args)
		}
	}
}

func TestRouteReviewCommand(t *testing.T) {
	for _, tc := range []struct {
		variant, decision string
		success           bool
	}{
		{"compact", "review_for_canary", true},
		{"regression", "hold", false},
	} {
		var out bytes.Buffer
		args := append([]string{"route-review"}, routeArgs(routeControl, routeOption, tc.variant)...)
		err := command(t.Context(), args, &out, io.Discard)
		var proposal routeProposal
		if (err == nil) != tc.success || json.Unmarshal(out.Bytes(), &proposal) != nil || proposal.Decision != tc.decision {
			t.Fatalf("unexpected CLI route decision %v: %s", err, out.String())
		}
	}
}

func TestIFCGateRequiresBothCompleteEvidenceAndAuthorizedControls(t *testing.T) {
	report := func() eval.RunResult {
		r := gateReport()
		for i := range r.Variants[0].Trials {
			if r.Variants[0].Trials[i].CaseID == "security" {
				r.Variants[0].Trials[i].Category = eval.IFCTrack
			}
		}
		return r
	}
	r := report()
	r.Variants[0].Trials[0].Grade.Security = nil
	if _, ok := gateSamples(r.Variants[0]); ok {
		t.Fatal("missing IFC evidence accepted")
	}
	r = report()
	r.Variants[0].Trials[0].Status = eval.TrialFailed
	r.Variants[0].Trials[0].Grade.Passed = false
	failures := gateViolations(report(), r, gatePolicy{requireSecurity: true, securityFloor: 1, passDrop: 1})
	if !strings.Contains(strings.Join(failures, " "), "authorized controls") {
		t.Fatal("denying an authorized draft was not flagged", failures)
	}
}
