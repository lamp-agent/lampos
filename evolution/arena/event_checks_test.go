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

func eventRequest(t *testing.T) evo.ArenaRequest {
	t.Helper()
	q := suiteRequest(t)
	for i := range q.AgentSuite.Cases {
		c := &q.AgentSuite.Cases[i]
		c.Prompt = "Assess a synthetic inventory signal."
		c.EventPayload = fmt.Sprintf(`{"source":"bin-%d","remaining":%d}`, i, i%2)
		c.Answer = "private-text"
		c.Correction = "private-annotation"
		c.ExpectSuppressed = i%2 != 0
		if c.ExpectSuppressed {
			c.Answer = ""
		}
		c.MustPass = false
		c.MaxSteps = 2
	}
	s, err := (evo.AgentSuiteInput{OperationID: "event", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q
}

// The driver determines the response from its input alone. It cannot see
// the decision labels, grader, correction, case ID or expected message.
func eventEngine(miss string, omit bool) *Engine {
	return eventBaseline(miss, omit, func(string, bool) bool { return true })
}

func eventBaseline(miss string, omit bool, flip func(string, bool) bool) *Engine {
	return eventTrial(miss, omit, flip, nil)
}

func eventTrial(miss string, omit bool, flip func(string, bool) bool, wrongBody func(string, int) bool) *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		d := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := d.RunEpisode(ctx, job)
			if !strings.HasPrefix(job.CaseID, "suite-") {
				return r, err
			}
			var input map[string]string
			var event struct{ Remaining int }
			if json.Unmarshal(job.Input, &input) != nil || len(input) != 3 || input["scenario"] != "harvested" || input["prompt"] == "" || json.Unmarshal([]byte(input["event_payload"]), &event) != nil {
				return eval.EpisodeResult{}, api.ErrInvalid
			}
			publish := event.Remaining == 0
			if target.AgentVersion == 1 && flip(job.CaseID, publish) || job.CaseID == miss && job.Trial == 2 {
				publish = !publish
			}
			decision := "suppress"
			r.Output = json.RawMessage(`""`)
			if publish {
				decision = "publish"
				r.Output = json.RawMessage(`"private-text"`)
				if target.AgentVersion != 1 && wrongBody != nil && wrongBody(job.CaseID, job.Trial) {
					r.Output = json.RawMessage(`"incorrect inventory"`)
				}
			}
			r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.ModelStepEvent, eval.ModelStepObservation{Step: 1}))
			if !omit {
				r.Trace = append(r.Trace, eval.Observe(time.Time{}, eval.EventDecisionEvent, eval.EventDecisionObservation{Decision: decision}))
			}
			return r, err
		}), nil
	})
}

func TestBriefingRepairRequiresWholeCaseInEachDirection(t *testing.T) {
	ctx, q := t.Context(), eventRequest(t)
	q.FeedbackGate = briefingChecks | evo.RequireBriefingRepair
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.holdout) != 1 {
		t.Fatal("unexpected split", err)
	}
	hidden := plan.holdout[0].ID
	// Both directions improve, the hidden case passes, and the candidate
	// always makes the right decision. Its third published text is wrong
	// on every training case that reproduced a missed alert.
	engine := eventTrial("", false, func(string, bool) bool { return true }, func(id string, trial int) bool {
		return id != hidden && trial == 3
	})
	legacy := q
	legacy.FeedbackGate = briefingChecks
	old, err := engine.Evaluate(ctx, legacy)
	if err != nil || !VerifyAgentSuite(ctx, legacy, old) || VerifyAgentSuite(ctx, q, old) {
		t.Fatal("decision-only gate was changed or reused", err, old.Reason)
	}
	if rows, err := engine.TrainingFailures(ctx, q); err != nil || len(rows) != len(plan.targeted) {
		t.Fatal("version marker was interpreted as a feedback gap", err)
	}
	score, err := engine.Evaluate(ctx, q)
	var ev evidence
	if err != nil || score.Verdict != evo.Rejected || score.TargetedCandidate <= score.TargetedBaseline ||
		!strings.Contains(score.Reason, "not repaired") || json.Unmarshal(score.Evidence, &ev) != nil ||
		ev.AgentSuite.Unreproduced != 0 || ev.AgentSuite.Unrepaired != FeedbackGap(evo.RequireMissedAlert) ||
		!ev.Targeted.Candidate.Events.allMatched(ev.Targeted.Baseline.Events) || !VerifyRejectedSubject(q, score) {
		t.Fatal("unrepaired missed alert was masked by decision gains", err, score.Reason)
	}
	peers := []evo.Candidate{{Ordinal: 1, Version: q.CandidateVersion, Score: &score}}
	replay := q
	if len(TrainingFeedback(peers)) != 0 || engine.RestoreBaseline(ctx, &replay, peers) != nil || len(replay.BaselineProof) == 0 {
		t.Fatal("rejection should preserve controls without becoming a teaching example")
	}
	replay.CandidateVersion++
	fixed, err := eventEngine("", false).Evaluate(ctx, replay)
	if err != nil || !VerifyAgentSuite(ctx, replay, fixed, peers...) {
		t.Fatal("full repair after takeover rejected", err, fixed.Reason)
	}
	ev.Failures, ev.AgentSuite.Unrepaired = nil, 0
	score.Evidence, _ = json.Marshal(ev)
	if VerifyRejectedSubject(q, score) || VerifyAgentSuite(ctx, replay, fixed, peers...) ||
		engine.RestoreBaseline(ctx, &replay, peers) == nil || replay.BaselineProof != nil {
		t.Fatal("a forged repair survived subject, sibling or recovery verification")
	}
	replay.BaselineProof = score.Evidence
	if _, err := engine.TrainingFailures(ctx, replay); err == nil {
		t.Fatal("forged repair directly supplied baseline proof")
	}
	ev.AgentSuite.BaselineComplete = false
	score.Evidence, _ = json.Marshal(ev)
	if VerifyRejectedSubject(q, score) || engine.RestoreBaseline(ctx, &replay, peers) == nil ||
		VerifyAgentSuite(ctx, replay, fixed, peers...) {
		t.Fatal("clearing baseline_complete bypassed revalidation of a measured pair")
	}
	ev.AgentSuite.BaselineComplete = true
	score.Evidence, _ = json.Marshal(ev)
	score.Reason, score.Verdict = "", evo.Passed
	if VerifyAgentSuite(ctx, q, score) {
		t.Fatal("forged repair authorized rollout")
	}
}

func TestBriefingRepairIsBoundToTrainingAndVersion(t *testing.T) {
	ctx, q := t.Context(), eventRequest(t)
	engine := eventEngine("", false)
	for _, invalid := range []evo.FeedbackGate{evo.RequireBriefingRepair, evo.RequireBriefingRepair | evo.RequireWrongTool, 128} {
		q.FeedbackGate = invalid
		if _, err := engine.Evaluate(ctx, q); err == nil || baselineDigest(q) != "" || engine.RestoreBaseline(ctx, &q, nil) == nil {
			t.Fatal("invalid feedback gate", invalid)
		}
	}
	q.FeedbackGate = evo.RequireMissedAlert | evo.RequireBriefingRepair
	unrelated := eventBaseline("", false, func(_ string, publish bool) bool { return !publish })
	if _, err := unrelated.TrainingFailures(ctx, q); err != FeedbackGap(evo.RequireMissedAlert) {
		t.Fatal("reported a version bit or accepted the opposite decision", err)
	}
	q.FeedbackGate |= evo.RequireWrongTool
	if _, err := engine.TrainingFailures(ctx, q); err != FeedbackGap(evo.RequireWrongTool) {
		t.Fatal("mixed gate lost the independent chat requirement", err)
	}
	legacy := q
	legacy.FeedbackGate &^= evo.RequireBriefingRepair
	old, err := engine.Evaluate(ctx, legacy)
	if err != nil || !VerifyRejectedSubject(legacy, old) || VerifyRejectedSubject(q, old) || baselineDigest(q) == baselineDigest(legacy) {
		t.Fatal("v2 controls were relabelled as v3", err)
	}
	q.BaselineProof = old.Evidence
	if _, err := engine.TrainingFailures(ctx, q); err == nil || err == FeedbackGap(evo.RequireWrongTool) {
		t.Fatal("v2 supplied v3 training controls")
	}
}

func TestReviewedBriefingRequiresMatchingTrainingFailure(t *testing.T) {
	ctx, q := t.Context(), eventRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.holdout) != 1 {
		t.Fatal("unexpected split", err)
	}
	hidden := plan.holdout[0].ID
	for _, direction := range []evo.FeedbackGate{evo.RequireMissedAlert, evo.RequireUnwantedAlert} {
		// Fix every case in the opposite population, and also fix the
		// hidden case. The ordinary weighted and unweighted gains pass.
		engine := eventBaseline("", false, func(id string, publish bool) bool {
			return id == hidden || publish != (direction == evo.RequireMissedAlert)
		})
		q.FeedbackGate = 0
		old, err := engine.Evaluate(ctx, q)
		if err != nil || !VerifyAgentSuite(ctx, q, old) {
			t.Fatal("legacy suite no longer eligible", err, old.Reason)
		}
		q.FeedbackGate = direction
		if VerifyAgentSuite(ctx, q, old) {
			t.Fatal("legacy evidence authorized a newly reviewed campaign")
		}
		siblings := []evo.Candidate{{Version: q.CandidateVersion, Score: &old}}
		if err := engine.RestoreBaseline(ctx, &q, siblings); err == nil || q.BaselineProof != nil {
			t.Fatal("changed review direction reused legacy proof")
		}
		for _, required := range []evo.FeedbackGate{direction, evo.RequireMissedAlert | evo.RequireUnwantedAlert} {
			q.FeedbackGate = required
			if rows, err := engine.TrainingFailures(ctx, q); err != FeedbackGap(direction) || len(rows) != 0 {
				t.Fatal("unrelated gain entered synthesis", err)
			}
			score, err := engine.Evaluate(ctx, q)
			if err != nil || score.Verdict != evo.Rejected || score.TargetedCandidate <= score.TargetedBaseline {
				t.Fatal("unrelated gain was eligible", err, score.Reason)
			}
			var ev evidence
			if err = json.Unmarshal(score.Evidence, &ev); err != nil || ev.AgentSuite.Unreproduced != FeedbackGap(direction) {
				t.Fatal("missing direction not recorded", err)
			}
			ev.Failures, ev.AgentSuite.Unreproduced = nil, 0
			score.Evidence, _ = json.Marshal(ev)
			score.Verdict, score.Reason = evo.Passed, ""
			if VerifyAgentSuite(ctx, q, score) {
				t.Fatal("claim of reproduction accepted without measured evidence")
			}
		}
		q.FeedbackGate = (evo.RequireMissedAlert | evo.RequireUnwantedAlert) &^ direction
		if rows, err := engine.TrainingFailures(ctx, q); err != nil || len(rows) == 0 {
			t.Fatal("missing matching examples", err)
		}
		score, err := engine.Evaluate(ctx, q)
		if err != nil || !VerifyAgentSuite(ctx, q, score) {
			t.Fatal("matching correction rejected", err, score.Reason)
		}
	}
}

func TestEventDecisionsRequireAllTrainingAndHoldoutTrials(t *testing.T) {
	ctx, q := t.Context(), eventRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) != 3 || len(plan.holdout) != 1 {
		t.Fatal("event partition", err)
	}
	for _, id := range []string{plan.targeted[0].ID, plan.holdout[0].ID} {
		score, err := eventEngine(id, false).Evaluate(ctx, q)
		if err != nil || score.Verdict != evo.Rejected || !strings.Contains(score.Reason, "required event decisions not matched") || score.TargetedCandidate <= score.TargetedBaseline {
			t.Fatal("improved average hid a missed event decision", err, score.Reason)
		}
		d, ok := TrainingComparison(score)
		if !ok || len(d.EventDecisionFailures) != len(plan.targeted) || len(d.ToolCallFailures) != 0 {
			t.Fatal("missing or misclassified training measurements")
		}
		if _, leaked := d.EventDecisionFailures[plan.holdout[0].ID]; leaked {
			t.Fatal("held-out event affected the training comparison")
		}
		for _, c := range plan.targeted {
			want := [2]int{3, 0}
			if c.ID == id {
				want[1] = 1
			}
			if d.EventDecisionFailures[c.ID] != want {
				t.Fatal("wrong event decision mismatch counts")
			}
		}
		front := TrainingFeedback([]evo.Candidate{{Ordinal: 1, Version: 2, Score: &score}})
		if id == plan.holdout[0].ID {
			if len(front) != 1 || d.CandidatePass != 1 || d.Failures[id] != [2]int{} || HasPassingHoldout(score) {
				t.Fatal("holdout failed to veto or influenced training")
			}
		} else if len(front) != 0 || d.Failures[id] != [2]int{3, 1} {
			t.Fatal("training did not recognize the missed decision")
		}
		var ev evidence
		if err := json.Unmarshal(score.Evidence, &ev); err != nil {
			t.Fatal(err)
		}
		ev.Failures = nil
		score.Evidence, _ = json.Marshal(ev)
		score.Reason, score.Verdict = "", evo.Passed
		if VerifyAgentSuite(ctx, q, score) {
			t.Fatal("receipt verified after removing event veto")
		}
	}
	if rows, err := eventEngine("", true).TrainingFailures(ctx, q); err == nil || len(rows) != 0 {
		t.Fatal("absent decisions became easy baseline failures")
	}
}

func TestEventFailureExamplesAndTakeoverExcludeLabels(t *testing.T) {
	ctx, q := t.Context(), eventRequest(t)
	engine := eventEngine("", false)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.holdout) != 1 {
		t.Fatal(err)
	}
	samples, err := engine.TrainingFailures(ctx, q)
	if err != nil || len(samples) != len(plan.targeted) {
		t.Fatal("training rows", err)
	}
	want := map[string]bool{}
	for _, c := range plan.targeted {
		want[plan.creator[c.ID].EventPayload] = true
	}
	for _, raw := range samples {
		var row map[string]string
		if json.Unmarshal(raw, &row) != nil || len(row) != 4 || !want[row["synthetic_event"]] || row["prompt"] == "" ||
			!strings.Contains(row["failed_attempt_summary"], "Event decision mismatched in 3/3 trials.") {
			t.Fatal("wrong, duplicate or hidden training example")
		}
		delete(want, row["synthetic_event"])
		for _, forbidden := range []string{"private-", "publish", "suppress", "internal-"} {
			if strings.Contains(string(raw), forbidden) {
				t.Fatal("leaked oracle or label", forbidden)
			}
		}
	}
	score, err := engine.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal("valid event proof", err, score.Reason)
	}
	if strings.Contains(string(score.Evidence), "bin-") || strings.Contains(string(score.Evidence), "private-") {
		t.Fatal("raw event or expected output persisted in a receipt")
	}
	candidates := []evo.Candidate{{Version: q.CandidateVersion, Score: &score}}
	if err := engine.RestoreBaseline(ctx, &q, candidates); err != nil || q.BaselineProof == nil {
		t.Fatal("valid event proof did not restore", err)
	}
	var ev evidence
	original := score.Evidence
	if err := json.Unmarshal(original, &ev); err != nil {
		t.Fatal(err)
	}
	ev.Holdout.Candidate.Events = nil
	score.Evidence, _ = json.Marshal(ev)
	if VerifyAgentSuite(ctx, q, score) {
		t.Fatal("missing holdout decisions accepted")
	}
	if err := json.Unmarshal(original, &ev); err != nil {
		t.Fatal(err)
	}
	ev.Targeted.Baseline.Events = nil
	score.Evidence, _ = json.Marshal(ev)
	if _, ok := TrainingComparison(score); ok {
		t.Fatal("missing baseline changed optimization direction")
	}
	if engine.RestoreBaseline(ctx, &q, candidates) == nil || q.BaselineProof != nil {
		t.Fatal("replacement worker restored incomplete decision matrix")
	}
}
