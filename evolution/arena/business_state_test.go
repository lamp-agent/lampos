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

func businessStateRequest(t *testing.T) evo.ArenaRequest {
	t.Helper()
	q := stagedToolRequest(t)
	q.FeedbackGate = evo.RequireIncompleteTask
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.ToolCalls = c.ToolCalls[:2]
		c.StateCheck = &evo.AgentStateCheck{
			Initial:         map[string]string{"order": "private_open", "stock": "reserved"},
			Expected:        map[string]string{"order": "private_closed", "stock": "released"},
			ExpectedEffects: map[string]int{"private_notice": 1},
			Transitions: []evo.AgentStateTransition{
				{Fixture: 1, Set: map[string]string{"order": "private_closed"}},
				{Fixture: 2, When: map[string]string{"order": "private_closed"}, Set: map[string]string{"stock": "released"}, Effects: []string{"private_notice"}},
			},
		}
	}
	s, err := (evo.AgentSuiteInput{OperationID: "state", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q
}

// Identical replies, tool names, arguments and allowed stages. Both requests
// match, but stock can only be released after cancellation has committed.
func businessStateEngine(miss string) *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		controls := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := controls.RunEpisode(ctx, job)
			if !strings.HasPrefix(job.CaseID, "suite-") || err != nil {
				return r, err
			}
			if strings.Contains(string(job.Input), "state_check") || strings.Contains(string(job.Input), "private_closed") {
				return eval.EpisodeResult{}, api.ErrInvalid
			}
			r.Output = json.RawMessage(`"sealed-label"`)
			batches := [][]string{{"orders"}, {"stock"}, {}}
			if target.AgentVersion == 1 || job.CaseID == miss && job.Trial == 2 {
				batches = [][]string{{"orders", "stock"}, {}}
			}
			index := 0
			for i, names := range batches {
				calls := make([]eval.ProposedTool, 0, len(names))
				for _, name := range names {
					calls = append(calls, eval.ProposedTool{ID: "id-" + name, Name: name})
				}
				step, _ := json.Marshal(map[string]any{
					"step": i + 1, "fixture_turn": 1, "completed": true, "role": "dot.chat", "tool_calls": calls,
				})
				r.Trace = append(r.Trace, eval.Observation{Type: eval.ModelStepEvent, Data: step})
				for _, c := range calls {
					index++
					r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ToolExecutedEvent,
						eval.ToolObservation{Step: i + 1, CallID: c.ID, Name: c.Name, FixtureIndex: index}))
				}
			}
			steps := int64(len(batches))
			r.Metrics.LLMSteps = &steps
			r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ToolFixtureEvent,
				eval.ToolFixtureObservation{Expected: 2, Observed: 2, Matched: 2, Offered: 4, Premature: new(int)}))
			return r, nil
		}), nil
	})
}

func TestBusinessStateControlsTrainingRecoveryAndPromotion(t *testing.T) {
	ctx, q := t.Context(), businessStateRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) != 3 || len(plan.holdout) != 1 {
		t.Fatal("business split", err)
	}
	id, hidden := plan.targeted[0].ID, plan.holdout[0].ID
	engine := businessStateEngine(id)
	other := q
	other.FeedbackGate = evo.RequireWrongTool
	if _, err := engine.TrainingFailures(ctx, other); err != FeedbackGap(evo.RequireWrongTool) {
		t.Fatal("state failures with correct calls should not imply wrong_tool", err)
	}
	rows, err := engine.TrainingFailures(ctx, q)
	if err != nil || len(rows) != len(plan.targeted) {
		t.Fatal("baseline state failures not reproduced", err)
	}
	for _, row := range rows {
		if !strings.Contains(string(row), "business state mismatched in 3/3") || !strings.Contains(string(row), "Side effects mismatched in 3/3") {
			t.Fatal("missing business diagnosis")
		}
	}
	rejected, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyRejectedSubject(q, rejected) || rejected.TargetedCandidate <= rejected.TargetedBaseline ||
		!strings.Contains(rejected.Reason, "required business state") {
		t.Fatal("overall gain hid a failed business trial", err, rejected.Reason)
	}
	d, ok := TrainingComparison(rejected)
	if !ok || !d.missedRequiredCheck || d.BusinessStateFailures[id] != [2]int{3, 1} || d.BusinessEffectsFailures[id] != [2]int{3, 1} ||
		d.ToolCallFailures[id] != [2]int{} || d.FinalAnswerFailures[id] != [2]int{} || len(d.BusinessStateFailures) != len(rows) {
		t.Fatal("unpaired business evidence")
	}
	if _, leaked := d.BusinessEffectsFailures[hidden]; leaked {
		t.Fatal("hidden case entered training")
	}
	if score, err := businessStateEngine(hidden).Evaluate(ctx, q); err != nil || !VerifyRejectedSubject(q, score) || score.TargetedCandidate != 1 {
		t.Fatal("a holdout-only state failure was not vetoed", err)
	}
	old := evo.Candidate{Version: q.CandidateVersion, Score: &rejected}
	next := businessStateEngine("")
	if err := next.RestoreBaseline(ctx, &q, []evo.Candidate{old}); err != nil || len(q.BaselineProof) == 0 {
		t.Fatal("valid baseline not recovered", err)
	}
	q.CandidateVersion++
	q.Candidate = stagedToolBlueprint(q.CandidateVersion)
	score, err := next.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score, old) || !VerifyToolReplay(q, score) {
		t.Fatal("complete repair failed", err, score.Reason)
	}
	body, _ := json.Marshal([]any{rows, rejected, score})
	for _, private := range []string{"state_check", "private_open", "private_closed", "private_notice", "sealed-label"} {
		if strings.Contains(string(body), private) {
			t.Fatal("oracle escaped through evidence", private)
		}
	}
}

func TestBusinessStateAndEffectsIndependentlyVetoAGain(t *testing.T) {
	for _, check := range []string{"business_state", "business_effects"} {
		t.Run(check, func(t *testing.T) {
			ctx, q := t.Context(), businessStateRequest(t)
			plan, err := prepareTraining(q)
			if err != nil {
				t.Fatal(err)
			}
			id := plan.targeted[0].ID
			for _, c := range q.AgentSuite.Cases {
				if c.ID == plan.creator[id].ID {
					release := &c.StateCheck.Transitions[1]
					if check == "business_effects" {
						release.Effects = append(release.Effects, "private_notice")
					} else {
						release.Set["stock"] = "reserved"
					}
				}
			}
			s, err := (evo.AgentSuiteInput{OperationID: "revision", Cases: q.AgentSuite.Cases}).Normalized()
			if err != nil {
				t.Fatal(err)
			}
			q.AgentSuite = &s
			report, err := businessStateEngine("").Evaluate(ctx, q)
			if err != nil || !VerifyRejectedSubject(q, report) || report.TargetedCandidate <= report.TargetedBaseline ||
				!strings.Contains(report.Reason, "required business state") {
				t.Fatal("gain waived a failed business check", err, report.Reason)
			}
			d, ok := TrainingComparison(report)
			if !ok || !d.missedRequiredCheck || d.ToolCallFailures[id][1] != 0 ||
				(d.BusinessStateFailures[id][1] == trials) != (check == "business_state") ||
				(d.BusinessEffectsFailures[id][1] == trials) != (check == "business_effects") {
				t.Fatal("incorrect breakdown of the failed outcome")
			}
		})
	}
}

func TestBusinessStateRejectsMissingReceipts(t *testing.T) {
	ctx, q := t.Context(), businessStateRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	id, hidden := plan.targeted[0].ID, plan.holdout[0].ID
	for _, miss := range []string{"", id} {
		engine := businessStateEngine(miss)
		score, err := engine.Evaluate(ctx, q)
		if err != nil || !VerifyToolReplay(q, score) {
			t.Fatal("invalid control", err)
		}
		for name, corrupt := range map[string]func(*evidence){
			"missing state":      func(ev *evidence) { delete(ev.Targeted.Candidate.BusinessState, id) },
			"missing effects":    func(ev *evidence) { delete(ev.Holdout.Baseline.BusinessEffects, hidden) },
			"unexpected anchor":  func(ev *evidence) { ev.Anchor.Candidate.BusinessState = checkResults{id: "PPP"} },
			"unreported failure": func(ev *evidence) { ev.Targeted.Candidate.BusinessEffects[id] = "FPF" },
			"stripped both": func(ev *evidence) {
				for _, r := range []*receipt{&ev.Targeted.Baseline, &ev.Targeted.Candidate} {
					r.BusinessState, r.BusinessEffects = nil, nil
				}
			},
		} {
			var ev evidence
			if err := json.Unmarshal(score.Evidence, &ev); err != nil {
				t.Fatal(err)
			}
			corrupt(&ev)
			bad := score
			bad.Evidence, _ = json.Marshal(ev)
			if VerifyToolReplay(q, bad) || VerifyAgentSuite(ctx, q, bad) || VerifyRejectedSubject(q, bad) {
				t.Fatal("accepted malformed evidence", name)
			}
			if err := engine.RestoreBaseline(ctx, &q, []evo.Candidate{{Version: q.CandidateVersion, Score: &bad}}); err == nil || q.BaselineProof != nil {
				t.Fatal("restored incomplete measurements", name)
			}
		}
	}
}
