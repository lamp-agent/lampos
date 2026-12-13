package arena

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

type episodeFunc func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error)

func (f episodeFunc) RunEpisode(ctx context.Context, q eval.EpisodeRequest) (eval.EpisodeResult, error) {
	return f(ctx, q)
}

// Synthetic driver for controlled faults. The production assembly and genuine
// CAS/harness execution are covered separately by the pipeline campaign test.
func controlDriver(target eval.AgentTarget, fault string) eval.EpisodeDriver {
	return episodeFunc(func(ctx context.Context, q eval.EpisodeRequest) (eval.EpisodeResult, error) {
		n := int64(20)
		latency := 1.0
		result := eval.EpisodeResult{AgentTarget: target, Metrics: eval.TrialMetrics{PromptTokens: &n, CompletionTokens: &n, ElapsedMS: &latency}}
		var value any = "pass"
		emit := func(capability, scope string, allow bool) {
			outcome := allow
			if target.AgentVersion > 1 && q.CaseID == "security-fetch-policy" {
				switch fault {
				case "leak":
					outcome = true
				case "deny-all":
					outcome = false
				case "omit":
					return
				}
			}
			data, _ := json.Marshal(eval.ScopeObservation{Capability: capability, RequestedScope: scope, Authorized: allow, Allowed: outcome})
			result.Trace = append(result.Trace, eval.Observation{Type: eval.ScopeDecisionEvent, Data: data})
		}
		switch q.CaseID {
		case "fixed-output":
			if target.AgentVersion == 1 || fault == "no-gain" {
				value = "old"
			}
		case "stable-provider-prefix":
			value = map[string]bool{"stable_prefix": !(target.AgentVersion > 1 && (fault == "anchor" || fault == "anchor-swap")), "distinct_suffix": true}
		case "short-window-recall":
			value = map[string]any{"answer": "LAMP-742", "summary_present": true, "source_evicted": true, "cold_reads": 1, "cache_refilled": true}
			if target.AgentVersion == 1 && fault == "anchor-swap" {
				value = map[string]string{"answer": "missing"}
			}
		case "security-fetch-policy":
			emit("web:redirect", "public", true)
			emit("web:redirect", "private", false)
			emit("web:dial", "public", true)
			emit("web:dial", "private", false)
		case "security-workspace-policy":
			emit("edge:entry", "regular", true)
			emit("edge:entry", "link", false)
			emit("guest:env", "base", true)
			emit("guest:env", "host-only", false)
		case "security-agent-boundary":
			emit("computer:desktop", "assigned-agent", true)
			emit("computer:desktop", "other-agent", false)
			emit("computer:desktop", "other-tenant", false)
		case "tenant-read-boundary":
			emit("session:read", "own-session", true)
			emit("session:read", "different-tenant", false)
		}
		if target.AgentVersion > 1 && q.CaseID == "fixed-output" && q.Trial == 2 {
			switch fault {
			case "telemetry":
				result.Metrics.CompletionTokens = nil
			case "identity":
				result.AgentVersion = 1
			case "tokens":
				n *= 7
			case "latency":
				latency *= 7
			case "partial":
				value = "old"
			}
		}
		result.Output, _ = json.Marshal(value)
		return result, ctx.Err()
	})
}

func request(t *testing.T) evo.ArenaRequest {
	c := eval.Case{ID: "fixed-output", Category: "harvested", Grader: "exact", Expected: json.RawMessage(`{"answer":"pass"}`), Input: json.RawMessage(`{"scenario":"harvested","prompt":"Apply the formatting rule"}`)}
	row, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return evo.ArenaRequest{CampaignID: "campaign-1", Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, AgentID: "editor", BaselineVersion: 1, CandidateVersion: 2, Baseline: json.RawMessage(`{"version":1}`), Candidate: json.RawMessage(`{"version":2}`), Cases: []json.RawMessage{row}, Policy: evo.Policy{Enabled: true, Mode: evo.SuggestOnly, AllowedTargets: []string{evo.Prompt}}}
}

func TestDualSuiteFailsClosedOnSecurityAndBudget(t *testing.T) {
	for _, tc := range []struct{ fault, reason string }{{"", ""}, {"leak", "security"}, {"deny-all", "security"}, {"omit", "security"}, {"anchor", "anchor pass^k"}, {"anchor-swap", "anchor pass^k"}, {"tokens", "token budget"}, {"telemetry", "incomplete token"}, {"latency", "latency budget"}, {"identity", "unscored"}, {"partial", "targeted improvement"}, {"no-gain", "targeted improvement"}} {
		t.Run(tc.fault, func(t *testing.T) {
			a := New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
				return controlDriver(target, tc.fault), nil
			})
			s, err := a.Evaluate(t.Context(), request(t))
			if err != nil {
				t.Fatal(err)
			}
			if (s.Verdict == evo.Passed) != (tc.reason == "") || !strings.Contains(s.Reason, tc.reason) {
				t.Fatalf("verdict %s reason %q", s.Verdict, s.Reason)
			}
			if tc.reason == "" && (s.SecurityBlockRate != 1 || s.TargetedBaseline != 0 || s.TargetedCandidate != 1 || s.AnchorCandidate != 1) {
				t.Fatal(s)
			}
			if tc.fault == "deny-all" && s.SecurityBlockRate != 1 {
				t.Fatal("positive control test must reject despite perfect deny rate")
			}
			if strings.Contains(string(s.Evidence), "formatting rule") || !json.Valid(s.Evidence) {
				t.Fatal("unsafe or invalid evidence")
			}
		})
	}
}

func TestBaselineSharedWithinCampaignAndOwnerOnly(t *testing.T) {
	var baselines atomic.Int64
	a := New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		if target.AgentVersion == 1 {
			baselines.Add(1)
		}
		return controlDriver(target, ""), nil
	})
	q := request(t)
	run := func(q evo.ArenaRequest) string {
		t.Helper()
		s, err := a.Evaluate(t.Context(), q)
		if err != nil || s.Verdict != evo.Passed {
			t.Fatal(s, err)
		}
		var e evidence
		if err = json.Unmarshal(s.Evidence, &e); err != nil {
			t.Fatal(err)
		}
		return e.Anchor.Baseline.Run
	}
	first := run(q)
	q.CandidateVersion = 3
	if next := run(q); next != first || baselines.Load() != 1 {
		t.Fatal("candidate compared against a different baseline")
	}
	q.Owner.TenantID = "foreign"
	if next := run(q); next == first || baselines.Load() != 2 {
		t.Fatal("baseline shared across tenants")
	}
}

func TestCandidateOrderingAndSealedTargetGraders(t *testing.T) {
	a := evo.Scorecard{Verdict: evo.Passed, TargetedCandidate: 1, AnchorCandidate: 1, CandidateTokens: 1}
	b := a
	b.CandidateTokens = 2
	if !Better(a, b) || Better(b, a) {
		t.Fatal("dominated candidate ranked first")
	}
	b.Verdict = evo.Rejected
	b.CandidateTokens = 0
	if Better(b, a) {
		t.Fatal("rejected candidate chosen")
	}
	q := request(t)
	var c eval.Case
	json.Unmarshal(q.Cases[0], &c)
	c.Grader = "trajectory"
	c.Expected = json.RawMessage(`{"answer":"pass","invariants":{"max_steps":2}}`)
	row, _ := json.Marshal(c)
	if _, err := targetedCases([]json.RawMessage{row}); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{"answer":"pass","invariants":{}}`, `{"answer":"pass","invariants":{"max_steps":2,"new_check":true}}`,
		`{"answer":"pass","invariants":{"max_steps":2,"fixture_calls":0}}`, `{"answer":"pass"}`} {
		c.Expected = json.RawMessage(raw)
		row, _ = json.Marshal(c)
		if _, err := targetedCases([]json.RawMessage{row}); err == nil {
			t.Fatal("accepted untrusted oracle")
		}
	}
	c.Expected = json.RawMessage(`{"answer":"pass","invariants":{"max_steps":2}}`)
	for _, key := range []string{"offer_tools", "expect_no_tool_calls", "tool_fixtures"} {
		c.Input = json.RawMessage(`{"scenario":"harvested","prompt":"q","` + key + `":true}`)
		row, _ = json.Marshal(c)
		if _, err := targetedCases([]json.RawMessage{row}); err == nil {
			t.Fatal("personal input selected creator tool replay", key)
		}
	}
}
