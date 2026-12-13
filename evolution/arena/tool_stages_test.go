package arena

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func stagedToolBlueprint(version int, names ...string) json.RawMessage {
	if len(names) == 0 {
		names = []string{"orders", "stock", "confirm", "cancel"}
	}
	var tools []string
	for _, name := range names {
		tools = append(tools, strings.Replace(catalogTool, `"name":"orders"`, `"name":"`+name+`"`, 1))
	}
	return json.RawMessage(fmt.Sprintf(`{"version":%d,"remote_tools":[%s]}`, version, strings.Join(tools, ",")))
}

func stagedToolRequest(t *testing.T) evo.ArenaRequest {
	t.Helper()
	q := fixtureRequest(t)
	q.FeedbackGate = evo.RequireWrongTool
	q.Baseline, q.Candidate = stagedToolBlueprint(1), stagedToolBlueprint(2)
	for i := range q.AgentSuite.Cases {
		row := &q.AgentSuite.Cases[i]
		row.MaxSteps = 3
		row.ToolCalls = []evo.AgentToolFixture{
			{Turn: 1, Stage: 1, Name: "orders", Arguments: `{"ref":"private-args"}`, Result: `{"state":"private-result"}`},
			{Turn: 1, Stage: 1, Name: "stock", Arguments: `{}`, Result: `{"count":3}`},
			{Turn: 1, Stage: 2, Name: "confirm", Arguments: `{}`, Result: `{"ok":true}`},
		}
	}
	s, err := (evo.AgentSuiteInput{OperationID: "staged", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q
}

// Reproduce the isolated driver's traces. Both arms propose the same calls.
// An early confirmation gets no execution receipt. The two lookups can run
// together in either order. Other cases improve only their final answers.
func stagedToolEngine(problem string, partial bool) *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		controls := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := controls.RunEpisode(ctx, job)
			if !strings.HasPrefix(job.CaseID, "suite-") || err != nil {
				return r, err
			}
			var in struct {
				Calls []evo.AgentToolFixture `json:"tool_fixtures"`
			}
			if json.Unmarshal(job.Input, &in) != nil || len(in.Calls) != 3 ||
				in.Calls[0].Stage != 1 || in.Calls[1].Stage != 1 || in.Calls[2].Stage != 2 {
				return eval.EpisodeResult{}, api.ErrInvalid
			}
			r.Output = json.RawMessage(`"sealed-label"`)
			if target.AgentVersion == 1 && job.CaseID != problem {
				r.Output = json.RawMessage(`"unrelated miss"`)
			}
			batches := [][]int{{2, 1}, {3}, {}}
			early := job.CaseID == problem && (target.AgentVersion == 1 || partial && job.Trial == 2)
			if early {
				batches[0], batches[1] = batches[1], batches[0]
			}
			summary := eval.ToolFixtureObservation{Expected: 3, Offered: 4, Premature: new(int)}
			for i, batch := range batches {
				calls := make([]eval.ProposedTool, 0, len(batch))
				for _, index := range batch {
					name := in.Calls[index-1].Name
					calls = append(calls, eval.ProposedTool{ID: "id-" + name, Name: name})
				}
				step, _ := json.Marshal(map[string]any{"step": i + 1, "fixture_turn": 1, "completed": true, "role": "dot.chat", "tool_calls": calls})
				r.Trace = append(r.Trace, eval.Observation{Type: eval.ModelStepEvent, Data: step})
				summary.Observed += len(calls)
				for j, call := range calls {
					event := eval.ToolExecutedEvent
					if early && batch[j] == 3 {
						event = eval.ToolStageBlockedEvent
						*summary.Premature++
					} else {
						summary.Matched++
					}
					r.Trace = append(r.Trace, eval.Observe(time.Time{}, event,
						eval.ToolObservation{Step: i + 1, CallID: call.ID, Name: call.Name, FixtureIndex: batch[j]}))
				}
			}
			steps := int64(len(batches))
			r.Metrics.LLMSteps = &steps
			r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ToolFixtureEvent, summary))
			return r, nil
		}), nil
	})
}

func TestToolStagesRequireRepairOnTheReportedTrainingCase(t *testing.T) {
	ctx, q := t.Context(), stagedToolRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) != 3 || len(plan.holdout) != 1 {
		t.Fatal("staged split", err)
	}
	id, hidden := plan.targeted[0].ID, plan.holdout[0].ID
	if rows, err := stagedToolEngine(hidden, false).TrainingFailures(ctx, q); err != FeedbackGap(evo.RequireWrongTool) || len(rows) != 0 {
		t.Fatal("held-out ordering error or unrelated answer triggered training", err)
	}
	engine := stagedToolEngine(id, true)
	rows, err := engine.TrainingFailures(ctx, q)
	if err != nil || len(rows) != len(plan.targeted) {
		t.Fatal("missing staged failures", err)
	}
	found, other := 0, 0
	for _, row := range rows {
		if strings.Contains(string(row), "tool calls mismatched in 3/3") && strings.Contains(string(row), "Final answer mismatched in 0/3") &&
			strings.Contains(string(row), " A later tool stage was requested too early in 3/3 trials.") {
			found++
		} else if strings.Contains(string(row), " A later tool stage was requested too early in 0/3 trials.") {
			other++
		}
	}
	if found != 1 || other != len(rows)-1 {
		t.Fatal("wrong stage was not recorded as an independent tool failure")
	}
	rejected, err := engine.Evaluate(ctx, q)
	var ev evidence
	if err != nil || rejected.Verdict != evo.Rejected || rejected.TargetedCandidate <= rejected.TargetedBaseline ||
		!VerifyRejectedSubject(q, rejected) || json.Unmarshal(rejected.Evidence, &ev) != nil {
		t.Fatal("an unrelated improvement masked an ordering error", err, rejected.Reason)
	}
	if ev.AgentSuite.Unreproduced != 0 || ev.AgentSuite.Unrepaired != FeedbackGap(evo.RequireWrongTool) ||
		ev.Targeted.Baseline.Fixtures[id] != "FFF" || ev.Targeted.Candidate.Fixtures[id] != "PFP" ||
		ev.Targeted.Baseline.ToolOrder[id] != "FFF" || ev.Targeted.Candidate.ToolOrder[id] != "PFP" ||
		ev.Targeted.Baseline.Answers[id] != "PPP" || ev.Targeted.Candidate.Answers[id] != "PPP" {
		t.Fatal("stage error was lost or attributed to the answer")
	}
	delta, ok := TrainingComparison(rejected)
	if !ok || delta.ToolCallFailures[id] != [2]int{3, 1} || !delta.missedRequiredCheck ||
		delta.ToolOrderFailures[id] != [2]int{3, 1} || len(delta.ToolOrderFailures) != len(rows) {
		t.Fatal("partial tool repair lost from training comparison")
	}
	if _, leaked := delta.ToolOrderFailures[hidden]; leaked {
		t.Fatal("held-out diagnosis leaked to training")
	}
	ev.AgentSuite.Unrepaired = 0
	forged := rejected
	forged.Evidence, _ = json.Marshal(ev)
	if VerifyRejectedSubject(q, forged) || VerifyToolReplay(q, forged) {
		t.Fatal("the partial repair was relabelled as complete")
	}
	old := evo.Candidate{Version: q.CandidateVersion, Score: &rejected}
	next := stagedToolEngine(id, false)
	if err := next.RestoreBaseline(ctx, &q, []evo.Candidate{old}); err != nil || len(q.BaselineProof) == 0 {
		t.Fatal("valid staged control not recovered", err)
	}
	q.CandidateVersion++
	q.Candidate = stagedToolBlueprint(q.CandidateVersion)
	score, err := next.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score, old) || !VerifyToolReplay(q, score) {
		t.Fatal("correctly ordered repair did not pass", err, score.Reason)
	}
	if delta, ok := TrainingComparison(score); !ok || delta.ToolOrderFailures[id] != [2]int{3, 0} || delta.missedRequiredCheck {
		t.Fatal("recovered baseline lost the measured order repair")
	}
	body, _ := json.Marshal([]any{rows, rejected, score})
	for _, private := range []string{"fixture_index", "fixture_turn", "private-args", "private-result", "sealed-label", "tool_fixtures", "confirm"} {
		if strings.Contains(string(body), private) {
			t.Fatal("private staged evidence escaped", private)
		}
	}
}

func TestToolStagesPinDistractorsOnEveryRevision(t *testing.T) {
	ctx, q := t.Context(), stagedToolRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) == 0 {
		t.Fatal("staged plan", err)
	}
	engine := stagedToolEngine(plan.targeted[0].ID, false)
	q.Candidate = stagedToolBlueprint(2, "cancel", "confirm", "stock", "orders")
	score, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal("reordering the same tools changed the comparison", err, score.Reason)
	}
	// Every expected name is still present. A malformed distractor or a
	// narrower catalog would make the candidate's task easier.
	invalid := stagedToolBlueprint(1, "orders", "stock", "confirm", "cancel", "cancel")
	if DeclaresFixtureTools(q.AgentSuite.Cases, invalid) {
		t.Fatal("ambiguous distractor accepted")
	}
	q.Candidate = stagedToolBlueprint(2, "orders", "stock", "confirm")
	if _, err := engine.Evaluate(ctx, q); err == nil || VerifyToolReplay(q, score) || VerifyAgentSuite(ctx, q, score) {
		t.Fatal("a candidate dropped a distractor without invalidating the proof")
	}
	siblings := []evo.Candidate{{Version: q.CandidateVersion, Blueprint: q.Candidate, Score: &score}}
	q.Candidate = nil
	if VerifyAgentSuite(ctx, q, score, siblings...) || engine.RestoreBaseline(ctx, &q, siblings) == nil || q.BaselineProof != nil {
		t.Fatal("reused a sibling tested with different tools")
	}
}

func TestToolStagesBindRecoveryAndRollout(t *testing.T) {
	ctx, q := t.Context(), stagedToolRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.holdout) != 1 {
		t.Fatal("staged split", err)
	}
	id, hidden := plan.targeted[0].ID, plan.holdout[0].ID
	for _, partial := range []bool{false, true} {
		engine := stagedToolEngine(id, partial)
		score, err := engine.Evaluate(ctx, q)
		if err != nil || !VerifyToolReplay(q, score) || (score.Verdict == evo.Rejected) != partial {
			t.Fatal("invalid control", err, score.Reason)
		}
		for _, change := range []string{id, hidden, "unstaged"} {
			other := stagedToolRequest(t)
			for i := range other.AgentSuite.Cases {
				c := &other.AgentSuite.Cases[i]
				if change == "unstaged" {
					for j := range c.ToolCalls {
						c.ToolCalls[j].Stage = 0
					}
				} else if c.ID == plan.creator[change].ID {
					c.ToolCalls[2].Stage = 1
				}
			}
			revised, err := (evo.AgentSuiteInput{OperationID: "changed", Cases: other.AgentSuite.Cases}).Normalized()
			if err != nil || revised.Digest == q.AgentSuite.Digest {
				t.Fatal("stage change did not change the suite digest", err)
			}
			other.AgentSuite = &revised
			changed, err := prepareTrials(ctx, other, false)
			if err != nil || len(changed.holdout) != 1 || changed.holdout[0].ID != hidden {
				t.Fatal("a stage change moved the holdout", err)
			}
			// Even rewriting the visible suite pin cannot rebind the scored
			// baseline to a different stage order or an unordered contract.
			var ev evidence
			if err := json.Unmarshal(score.Evidence, &ev); err != nil {
				t.Fatal(err)
			}
			ev.AgentSuite.Digest = revised.Digest
			rebound := score
			rebound.Evidence, _ = json.Marshal(ev)
			if VerifyToolReplay(other, rebound) || VerifyRejectedSubject(other, rebound) || VerifyAgentSuite(ctx, other, rebound) {
				t.Fatal("stage-incompatible proof reused for assessment or rollout", change)
			}
			candidates := []evo.Candidate{{Version: other.CandidateVersion, Score: &rebound}}
			if engine.RestoreBaseline(ctx, &other, candidates) == nil || other.BaselineProof != nil {
				t.Fatal("stage-incompatible proof restored", change)
			}
		}
	}
}

func TestToolStagesRequirePairedOrderCriteria(t *testing.T) {
	for _, tc := range []struct {
		name     string
		staged   bool
		criteria map[string]float64
		valid    bool
	}{
		{"no proposals", true, map[string]float64{"fixture_calls": 0, "fixture_order": 1}, true},
		{"premature proposal", true, map[string]float64{"fixture_calls": 0, "fixture_order": 0}, true},
		{"unordered", false, map[string]float64{"fixture_calls": 1}, true},
		{"missing", true, map[string]float64{"fixture_calls": 0}, false},
		{"extra", false, map[string]float64{"fixture_calls": 0, "fixture_order": 1}, false},
		{"fractional", true, map[string]float64{"fixture_calls": 0, "fixture_order": .5}, false},
		{"contradiction", true, map[string]float64{"fixture_calls": 1, "fixture_order": 0}, false},
	} {
		checks := trialChecks{Fixtures: checkResults{"q": ""}}
		if tc.staged {
			checks.ToolOrder = checkResults{"q": ""}
		}
		if checks.record("q", 1, eval.TrialFailed, tc.criteria) != tc.valid {
			t.Error("unexpected accepted criteria", tc.name)
		}
	}
}

func TestToolStagesRejectInconsistentOrderEvidence(t *testing.T) {
	ctx, q := t.Context(), stagedToolRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) != 3 || len(plan.holdout) != 1 {
		t.Fatal("staged split", err)
	}
	id, other := plan.targeted[0].ID, plan.targeted[1].ID
	for _, partial := range []bool{false, true} {
		engine := stagedToolEngine(id, partial)
		score, err := engine.Evaluate(ctx, q)
		if err != nil || !VerifyToolReplay(q, score) || VerifyAgentSuite(ctx, q, score) == partial {
			t.Fatal("invalid control", err, score.Reason)
		}
		for name, damage := range map[string]func(comparison){
			"missing baseline":  func(pair comparison) { delete(pair.Baseline.ToolOrder, id) },
			"missing candidate": func(pair comparison) { delete(pair.Candidate.ToolOrder, id) },
			"partial":           func(pair comparison) { pair.Baseline.ToolOrder[id] = "FF" },
			"unknown trial":     func(pair comparison) { pair.Baseline.ToolOrder[id] = "FFX" },
			// Both aggregate trials failed. Failing a different trial's call
			// (even with the same count) cannot justify an early request.
			"wrong ordinal": func(pair comparison) {
				pair.Baseline.ToolOrder[other] = "PFP"
				pair.Baseline.Fixtures[other] = "FPP"
			},
			"no matching call check": func(pair comparison) {
				delete(pair.Baseline.Fixtures, other)
				delete(pair.Candidate.Fixtures, other)
			},
		} {
			var ev evidence
			if err := json.Unmarshal(score.Evidence, &ev); err != nil {
				t.Fatal(err)
			}
			damage(ev.Targeted)
			bad := score
			bad.Evidence, _ = json.Marshal(ev)
			if _, ok := TrainingComparison(bad); ok || VerifyToolReplay(q, bad) || VerifyAgentSuite(ctx, q, bad) || VerifyRejectedSubject(q, bad) {
				t.Fatal("trusted inconsistent staged evidence", name)
			}
			siblings := []evo.Candidate{{Version: q.CandidateVersion, Score: &bad}}
			if engine.RestoreBaseline(ctx, &q, siblings) == nil || q.BaselineProof != nil {
				t.Fatal("restored inconsistent staged evidence", name)
			}
		}
	}
}

func TestToolStagesPairOnlyFailedTrainingCases(t *testing.T) {
	arm := func(calls, order string) receipt {
		return receipt{Dataset: "matrix", Trials: 6, K: trials, LatencyMS: 1, PassAll: .5,
			Issues: []trialIssue{{Case: "failed", Trial: 2, Status: eval.TrialFailed}},
			trialChecks: trialChecks{
				Fixtures:  checkResults{"failed": calls, "passed": "PPP"},
				ToolOrder: checkResults{"failed": order, "passed": "PPP"},
			},
		}
	}
	// A candidate that skips all calls on its second attempt can have zero
	// early calls. The missed action must still veto the training gain.
	raw, _ := json.Marshal(evidence{Targeted: comparison{arm("PFP", "PFP"), arm("PFP", "PPP")}})
	d, ok := TrainingComparison(evo.Scorecard{Evidence: raw})
	if !ok || !d.missedRequiredCheck || len(d.ToolOrderFailures) != 1 || d.ToolOrderFailures["failed"] != [2]int{1, 0} ||
		d.ToolCallFailures["failed"] != [2]int{1, 1} {
		t.Fatal("passing sample leaked or a missing call counted as a repair")
	}
}

func TestToolStagesCheckMeasuredHoldoutBeforeReusingBaseline(t *testing.T) {
	ctx, q := t.Context(), stagedToolRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.holdout) != 1 {
		t.Fatal("staged split", err)
	}
	engine := stagedToolEngine(plan.targeted[0].ID, false)
	score, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal("invalid control", err)
	}
	for _, tc := range []struct {
		name       string
		damage     func(*evidence)
		unmeasured bool
	}{
		{"missing baseline", func(ev *evidence) { ev.Holdout.Baseline.ToolOrder = nil }, false},
		{"missing candidate", func(ev *evidence) { ev.Holdout.Candidate.ToolOrder = nil }, false},
		{"both dropped", func(ev *evidence) { ev.Holdout.Baseline.ToolOrder, ev.Holdout.Candidate.ToolOrder = nil, nil }, false},
		{"unfinished candidate", func(ev *evidence) { ev.Holdout.Candidate = receipt{} }, true},
	} {
		var ev evidence
		if err := json.Unmarshal(score.Evidence, &ev); err != nil {
			t.Fatal(err)
		}
		tc.damage(&ev)
		damaged := score
		damaged.Evidence, _ = json.Marshal(ev)
		if _, ok := TrainingComparison(damaged); !ok || VerifyToolReplay(q, damaged) || VerifyAgentSuite(ctx, q, damaged) {
			t.Fatal("held-out evidence affected training or passed promotion", tc.name)
		}
		damaged.Verdict = evo.Rejected
		siblings := []evo.Candidate{{Version: q.CandidateVersion, Score: &damaged}}
		req := q
		restored := engine.RestoreBaseline(ctx, &req, siblings) == nil
		if VerifyRejectedSubject(q, damaged) != tc.unmeasured || restored != tc.unmeasured || (req.BaselineProof != nil) != tc.unmeasured {
			t.Fatal("failed to distinguish missing order from an unfinished holdout", tc.name)
		}
	}
}

func TestToolStagesRejectOrderReceiptsOnUnorderedSuites(t *testing.T) {
	ctx, q := t.Context(), fixtureRequest(t)
	engine := fixtureEngine("", false)
	score, err := engine.Evaluate(ctx, q)
	var ev evidence
	if err != nil || !VerifyAgentSuite(ctx, q, score) || json.Unmarshal(score.Evidence, &ev) != nil {
		t.Fatal("invalid unordered control", err)
	}
	if d, ok := TrainingComparison(score); !ok || d.ToolOrderFailures != nil {
		t.Fatal("unordered tool calls manufactured an order diagnosis")
	}
	// A consistent-looking pair could otherwise supply false feedback on
	// the legacy path, which does not require a full matrix recheck.
	ev.Targeted.Baseline.ToolOrder = ev.Targeted.Baseline.Fixtures
	ev.Targeted.Candidate.ToolOrder = ev.Targeted.Candidate.Fixtures
	score.Evidence, _ = json.Marshal(ev)
	if VerifyAgentSuite(ctx, q, score) || VerifyToolReplay(q, score) {
		t.Fatal("unordered calls accepted order measurements")
	}
	score.Verdict = evo.Rejected
	siblings := []evo.Candidate{{Version: q.CandidateVersion, Score: &score}}
	if VerifyRejectedSubject(q, score) || engine.RestoreBaseline(ctx, &q, siblings) == nil || q.BaselineProof != nil {
		t.Fatal("reused unsolicited order measurements")
	}
}
