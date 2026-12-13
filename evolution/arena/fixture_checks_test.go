package arena

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func fixtureRequest(t *testing.T) evo.ArenaRequest {
	t.Helper()
	q := suiteRequest(t)
	q.ToolReplayPolicy = evo.ToolReplayDisabled
	q.Baseline = json.RawMessage(`{"version":1,"remote_tools":[{"name":"orders"}]}`)
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.Answer = "sealed-label"
		c.MustPass = false
		c.MaxSteps = 2
		c.ToolCalls = []evo.AgentToolFixture{{Turn: 1, Name: "orders", Arguments: `{"ref":"private-args"}`, Result: `{"state":"private-result"}`}}
	}
	s, err := (evo.AgentSuiteInput{OperationID: "fixtures", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q
}

func TestToolReplayPolicySeparatesControlsAndReceipts(t *testing.T) {
	ctx, q := t.Context(), fixtureRequest(t)
	engine := fixtureEngine("", false)
	report, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, report) || !VerifyToolReplay(q, report) {
		t.Fatal("valid tool score", err)
	}
	other := q
	other.ToolReplayPolicy = evo.ToolReplayCheckpoint
	if VerifyAgentSuite(ctx, other, report) || VerifyToolReplay(other, report) {
		t.Fatal("crossed tool replay policies")
	}
	other.BaselineProof = report.Evidence
	if rows, err := engine.TrainingFailures(ctx, other); err == nil || len(rows) > 0 {
		t.Fatal("wrong policy supplied mutation inputs")
	}
	var ev evidence
	if err := json.Unmarshal(report.Evidence, &ev); err != nil {
		t.Fatal(err)
	}
	testRejected := func(name string, req evo.ArenaRequest, altered evidence, verdict string) {
		t.Helper()
		score := report
		score.Verdict = verdict
		score.Evidence, _ = json.Marshal(altered)
		if VerifyAgentSuite(ctx, req, score) || VerifyToolReplay(req, score) {
			t.Fatal(name, "passed proof verification")
		}
		req.BaselineProof = score.Evidence
		if err := engine.RestoreBaseline(ctx, &req, []evo.Candidate{{Version: req.CandidateVersion, Score: &score}}); err == nil || req.BaselineProof != nil {
			t.Fatal(name, "reused by a replacement worker")
		}
	}
	// Renaming a mode without changing the subject digest must not convert
	// a prior measurement. Neither may stripping both fields emulate a new one.
	ev.AgentSuite.ToolReplay = string(other.ToolReplayPolicy)
	testRejected("renamed", other, ev, evo.Passed)
	legacy := q
	legacy.AgentSuite = nil
	ev.AgentSuite.ToolReplay = ""
	ev.AgentSuite.BaselineDigest = baselineDigest(legacy)
	testRejected("pre-durable", q, ev, evo.Passed)
	ev.AgentSuite.BaselineComplete = false
	testRejected("incomplete old rejection", q, ev, evo.Rejected)
	for _, mode := range []evo.ToolReplayPolicy{"", "unrecognized"} {
		missing := q
		missing.ToolReplayPolicy = mode
		if _, err := engine.Evaluate(ctx, missing); err == nil || baselineDigest(missing) != "" {
			t.Fatal("tool run accepted an unknown policy")
		}
	}
}

func TestReplayPolicyAppliesToHoldoutOnlyToolsWithoutChangingTextSuites(t *testing.T) {
	ctx, q := t.Context(), fixtureRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.holdout) != 1 {
		t.Fatal(err)
	}
	hidden := plan.creator[plan.holdout[0].ID].ID
	for i := range q.AgentSuite.Cases {
		if q.AgentSuite.Cases[i].ID != hidden {
			q.AgentSuite.Cases[i].ToolCalls = nil
		}
	}
	revised, err := (evo.AgentSuiteInput{OperationID: "hidden-only", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &revised
	plan, err = prepareTrials(ctx, q, false)
	if err != nil || len(plan.holdout) != 1 || plan.creator[plan.holdout[0].ID].ID != hidden {
		t.Fatal("unexpected partition", err)
	}
	for _, tc := range []struct {
		req      evo.ArenaRequest
		expected int
	}{{q, 2}, {suiteRequest(t), 1}} {
		req := tc.req
		var b baselines
		runs := 0
		var prior string
		for _, mode := range []evo.ToolReplayPolicy{evo.ToolReplayDisabled, evo.ToolReplayCheckpoint, evo.ToolReplayCheckpoint} {
			req.ToolReplayPolicy = mode
			if _, err := b.get(ctx, req, func() measurements { runs++; return measurements{} }); err != nil {
				t.Fatal(err)
			}
			digest := baselineDigest(req)
			if digest == "" || prior != "" && (digest == prior) != (tc.expected == 1) {
				t.Fatal("control digest did not track actual fixture use")
			}
			if mode == evo.ToolReplayDisabled {
				prior = digest
			}
		}
		if runs != tc.expected {
			t.Fatal("unexpected control reuse", runs, tc.expected)
		}
	}
}

// Correct final text and identical budgets in all arms. Remove a single
// trial's match even though the baseline missed *every* trial of that case.
func fixtureEngine(miss string, omitSummary bool) *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		d := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := d.RunEpisode(ctx, job)
			if !strings.HasPrefix(job.CaseID, "suite-") {
				return r, err
			}
			r.Output = json.RawMessage(`"sealed-label"`)
			step := eval.ModelStepObservation{Step: 1}
			summary := eval.ToolFixtureObservation{Expected: 1}
			var input struct {
				OfferTools bool `json:"offer_tools"`
			}
			if err := json.Unmarshal(job.Input, &input); err != nil {
				return eval.EpisodeResult{}, err
			}
			if input.OfferTools {
				summary.Expected, summary.Offered = 0, 1
				if target.AgentVersion == 1 || job.CaseID == miss && job.Trial == 3 {
					step.ToolCalls = []eval.ProposedTool{{Name: "orders", ID: "id"}}
					summary.Observed = 1
				}
			} else if target.AgentVersion != 1 {
				step.ToolCalls = []eval.ProposedTool{{Name: "orders", ID: "id"}}
				summary.Observed = 1
				if job.CaseID != miss || job.Trial != 2 {
					summary.Matched = 1
				}
			}
			r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ModelStepEvent, step))
			if summary.Matched > 0 {
				r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ToolExecutedEvent, eval.ToolObservation{Step: 1, Name: "orders", CallID: "id"}))
			}
			if !omitSummary {
				r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ToolFixtureEvent, summary))
			}
			return r, err
		}), nil
	})
}

func TestFixtureCallMissVetoesAnOtherwiseImprovedCandidate(t *testing.T) {
	ctx, q := t.Context(), fixtureRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{plan.targeted[0].ID, plan.holdout[0].ID} {
		score, err := fixtureEngine(id, false).Evaluate(ctx, q)
		if err != nil || score.Verdict != evo.Rejected || !strings.Contains(score.Reason, "required tool calls not matched") || score.TargetedCandidate <= score.TargetedBaseline {
			t.Fatal("a textual gain hid a missed tool", err, score.Reason)
		}
		d, ok := TrainingComparison(score)
		if !ok || len(d.ToolCallFailures) != len(plan.targeted) || len(d.EventDecisionFailures) != 0 {
			t.Fatal("missing or misclassified training measurements")
		}
		if _, leaked := d.ToolCallFailures[plan.holdout[0].ID]; leaked {
			t.Fatal("held-out call affected the training comparison")
		}
		for _, c := range plan.targeted {
			want := [2]int{3, 0}
			if c.ID == id {
				want[1] = 1
			}
			if d.ToolCallFailures[c.ID] != want {
				t.Fatal("wrong tool call mismatch counts")
			}
		}
		front := TrainingFeedback([]evo.Candidate{{Ordinal: 1, Version: 2, Score: &score}})
		if id == plan.holdout[0].ID {
			if len(front) != 1 || d.CandidatePass != 1 || d.Failures[id] != [2]int{} || HasPassingHoldout(score) {
				t.Fatal("holdout influenced training or failed to veto")
			}
		} else if len(front) != 0 || d.Failures[id] != [2]int{3, 1} {
			t.Fatal("wrong training signal")
		}
		// A changed verdict with failures removed must not pass verification.
		var ev evidence
		if err := json.Unmarshal(score.Evidence, &ev); err != nil {
			t.Fatal(err)
		}
		ev.Failures = nil
		score.Evidence, _ = json.Marshal(ev)
		score.Reason, score.Verdict = "", evo.Passed
		if VerifyAgentSuite(ctx, q, score) {
			t.Fatal("promoted after removing veto reason")
		}
	}
	if rows, err := fixtureEngine("", true).TrainingFailures(ctx, q); err == nil || len(rows) != 0 {
		t.Fatal("absent observations became baseline misses")
	}
}

func TestFixtureProofBindsPrivateInputsAndAllTrials(t *testing.T) {
	ctx, q := t.Context(), fixtureRequest(t)
	a := fixtureEngine("", false)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	hidden := plan.creator[plan.holdout[0].ID]
	samples, err := a.TrainingFailures(ctx, q)
	if err != nil || len(samples) != 3 {
		t.Fatal("unexpected training records", err)
	}
	s, err := a.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, s) {
		t.Fatal("valid receipt", err, s.Reason)
	}
	body, _ := json.Marshal([]any{samples, s})
	for _, text := range []string{"orders", "private-args", "private-result", "sealed-label", hidden.Prompt, hidden.ID} {
		if strings.Contains(string(body), text) {
			t.Fatalf("leaked %s to observations or public evidence", text)
		}
	}
	damaged := func(edit func(*evidence)) evo.Scorecard {
		clone := s
		var ev evidence
		if err := json.Unmarshal(s.Evidence, &ev); err != nil {
			t.Fatal(err)
		}
		edit(&ev)
		clone.Evidence, _ = json.Marshal(ev)
		return clone
	}
	for _, edit := range []func(*evidence){
		func(ev *evidence) { ev.Holdout.Candidate.Fixtures = nil },
		func(ev *evidence) { ev.Targeted.Candidate.Fixtures[plan.targeted[0].ID] = "PP" },
		func(ev *evidence) { ev.Targeted.Candidate.Fixtures[plan.targeted[0].ID] = "PFP" },
		func(ev *evidence) { ev.Targeted.Candidate.Fixtures[plan.holdout[0].ID] = "PPP" },
	} {
		bad := damaged(edit)
		if VerifyAgentSuite(ctx, q, bad) {
			t.Fatal("accepted damaged per-trial proof")
		}
	}
	bad := damaged(func(ev *evidence) { ev.Targeted.Baseline.Fixtures = nil })
	if _, ok := TrainingComparison(bad); ok {
		t.Fatal("missing baseline fixture proof affected the next generation")
	}
	if a.RestoreBaseline(ctx, &q, []evo.Candidate{{Version: q.CandidateVersion, Score: &bad}}) == nil || q.BaselineProof != nil {
		t.Fatal("restored incomplete fixture matrix")
	}
	for _, change := range []string{"arguments", "result"} {
		changed := hidden
		changed.ToolCalls = []evo.AgentToolFixture{hidden.ToolCalls[0]}
		if change == "arguments" {
			changed.ToolCalls[0].Arguments = `{"ref":"another"}`
		} else {
			changed.ToolCalls[0].Result = `{"state":"another"}`
		}
		input := evo.AgentSuiteInput{OperationID: "modified", Cases: append([]evo.AgentSuiteCase{}, q.AgentSuite.Cases...)}
		for i := range input.Cases {
			if input.Cases[i].ID == hidden.ID {
				input.Cases[i] = changed
			}
		}
		next, err := input.Normalized()
		if err != nil || next.Digest == q.AgentSuite.Digest {
			t.Fatal("unchanged suite fingerprint", err)
		}
		other := q
		other.AgentSuite = &next
		revised, err := prepareTrials(ctx, other, false)
		if err != nil || len(revised.holdout) != 1 || revised.holdout[0].ID != plan.holdout[0].ID {
			t.Fatal("private field moved holdout", err)
		}
		// Even substituting a new suite pin cannot change the old dataset hash.
		rebound := damaged(func(ev *evidence) { ev.AgentSuite.Digest = next.Digest })
		if VerifyAgentSuite(ctx, other, rebound) || a.RestoreBaseline(ctx, &other, []evo.Candidate{{Version: q.CandidateVersion, Score: &rebound}}) == nil {
			t.Fatal("reused receipt after changing private " + change)
		}
	}
}
