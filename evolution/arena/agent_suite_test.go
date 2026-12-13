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
	"github.com/lamp-agent/lampos/eval/graders"
)

func TestAgentSuiteGraderSemantics(t *testing.T) {
	for _, tc := range []struct {
		grader, answer, pass, fail string
	}{
		{"exact", "Hello World", "hello    world", "world"},
		{"contains", "X.*", "before X.* after", "Xsuffix"},
		{"json_equal", `{"x":1,"a":[true]}`, `{"a":[true],"x":1.0}`, `{"a":[true],"x":"1"}`},
	} {
		t.Run(tc.grader, func(t *testing.T) {
			s, err := (evo.AgentSuiteInput{OperationID: "test", Cases: []evo.AgentSuiteCase{
				{ID: "q", Prompt: "Input", Answer: tc.answer, Grader: tc.grader, MaxSteps: 1},
			}}).Normalized()
			if err != nil {
				t.Fatal(err)
			}
			raw, err := s.TargetedCases()
			var c eval.Case
			if err != nil || json.Unmarshal(raw[0], &c) != nil {
				t.Fatal(err)
			}
			for _, item := range []struct {
				reply string
				steps int
				ok    bool
			}{{tc.pass, 1, true}, {tc.pass, 0, false}, {tc.pass, 2, false}, {tc.fail, 1, false}} {
				r := eval.EpisodeResult{}
				r.Output, _ = json.Marshal(item.reply)
				for i := range item.steps {
					data, _ := json.Marshal(map[string]int{"step": i})
					r.Trace = append(r.Trace, eval.Observation{Type: eval.ModelStepEvent, Data: data})
				}
				g, err := (graders.Pipeline{}).GradeEpisode(t.Context(), c, r)
				if err != nil || g.Passed != item.ok {
					t.Fatal(item, g, err)
				}
			}
		})
	}
}

func suiteRequest(t *testing.T) evo.ArenaRequest {
	t.Helper()
	q := request(t)
	q.Cases = nil
	s, err := (evo.AgentSuiteInput{OperationID: "v1", Cases: []evo.AgentSuiteCase{
		{ID: "internal-a", Prompt: "Question A", Answer: "Secret A", Correction: "Owner hint A", Priority: 5, MustPass: true},
		{ID: "internal-b", Prompt: "Question B", Answer: "Secret B", Correction: "Owner hint B", Priority: 4, MustPass: true},
		{ID: "internal-c", Prompt: "Question C", Answer: "Secret C", Priority: 3, MustPass: true},
		{ID: "internal-d", Prompt: "Question D", Answer: "Secret D", Priority: 2, MustPass: true},
	}}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	return q
}

func TestAgentSuiteBaselineFailuresAndRolloutProof(t *testing.T) {
	ctx, q := t.Context(), suiteRequest(t)
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) != 3 || len(plan.holdout) != 1 {
		t.Fatal(err)
	}
	hidden, passing := plan.holdout[0].ID, plan.targeted[0].ID
	var baselines atomic.Int64
	a := New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		if target.AgentVersion == q.BaselineVersion {
			baselines.Add(1)
		}
		driver := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, job eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := driver.RunEpisode(ctx, job)
			if item, ok := plan.creator[job.CaseID]; ok {
				if strings.Contains(string(job.Input), "Secret") || strings.Contains(string(job.Input), "must_pass") {
					t.Error("grading oracle reached Agent")
				}
				answer := item.Answer
				if target.AgentVersion == 1 && job.CaseID != passing || target.AgentVersion == 3 && job.CaseID == hidden {
					answer = "miss"
				}
				r.Output, _ = json.Marshal(answer)
			}
			return r, err
		}), nil
	})
	failures, err := a.TrainingFailures(ctx, q)
	if err != nil || len(failures) != 2 {
		t.Fatal("training failures", err, len(failures))
	}
	last := 6
	for _, raw := range failures {
		var row map[string]string
		if json.Unmarshal(raw, &row) != nil {
			t.Fatal("bad training sample")
		}
		id := row["_training_id"]
		item, ok := plan.creator[id]
		if !ok || id == hidden || id == passing || row["prompt"] != item.Prompt || row["human_correction"] != item.Correction || item.Priority >= last ||
			strings.Contains(string(raw), "Secret") || !strings.Contains(row["failed_attempt_summary"], "3/3") {
			t.Fatal("invalid failure projection or priority order")
		}
		last = item.Priority
	}
	score, err := a.Evaluate(ctx, q)
	if err != nil || score.Verdict != evo.Passed || score.TargetedCandidate != 1 || !VerifyAgentSuite(ctx, q, score) || baselines.Load() != 1 {
		t.Fatalf("unexpected decision score=%+v err=%v", score, err)
	}
	for _, text := range []string{"internal-", "Secret", "Question"} {
		if strings.Contains(string(score.Evidence), text) {
			t.Error("safe receipt included raw case material")
		}
	}
	other := q
	other.CampaignID = "other"
	if VerifyAgentSuite(ctx, other, score) {
		t.Fatal("replayed another campaign's score")
	}
	version := *q.AgentSuite
	version.Version++
	other = q
	other.AgentSuite = &version
	if VerifyAgentSuite(ctx, other, score) {
		t.Fatal("replayed another version's score")
	}
	rows := []evo.Candidate{{Version: 2, Score: &score}, {Version: 3}}
	for _, edit := range []func(*evo.ArenaRequest){
		func(q *evo.ArenaRequest) { q.CampaignID = "sibling-campaign" },
		func(q *evo.ArenaRequest) { q.Owner.TenantID = "foreign" },
		func(q *evo.ArenaRequest) { q.Owner.UserID = "other" },
		func(q *evo.ArenaRequest) { q.AgentID = "another" },
		func(q *evo.ArenaRequest) { q.Baseline = json.RawMessage(`{"version":1,"system_prompt":"different"}`) },
		func(q *evo.ArenaRequest) { q.BaselineVersion++ },
		func(q *evo.ArenaRequest) { q.Cases = request(t).Cases },
		func(q *evo.ArenaRequest) { q.AgentSuite = &version },
	} {
		altered := q
		edit(&altered)
		if a.RestoreBaseline(ctx, &altered, rows) == nil || len(altered.BaselineProof) > 0 {
			t.Fatal("baseline accepted into a different matrix")
		}
	}
	// Keep a cold worker incapable of running the baseline. Both the next
	// training step and sibling evaluation must consume only the stored arm.
	cold := New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		t.Error("recovered baseline was rerun")
		return nil, api.ErrConflict
	})
	resumed := q
	if err := cold.RestoreBaseline(ctx, &resumed, rows); err != nil {
		t.Fatal(err)
	}
	repeated, err := cold.TrainingFailures(ctx, resumed)
	if err != nil || len(repeated) != len(failures) || string(repeated[0]) != string(failures[0]) {
		t.Fatal("training sample drift after restore", err)
	}
	for _, edit := range []func(*evidence){
		func(e *evidence) { e.Holdout = nil },
		func(e *evidence) { e.Targeted.Candidate.Tokens *= 100 },
		func(e *evidence) { e.Anchor.Candidate.LatencyMS *= 100 },
		func(e *evidence) { e.AgentSuite.RequiredPassed = false },
		func(e *evidence) { e.AgentSuite.Digest = "wrong" },
		func(e *evidence) { e.AgentSuite.BaselineComplete = false },
		func(e *evidence) { e.AgentSuite.BaselineDigest = "wrong" },
		func(e *evidence) { e.Targeted.Baseline.Issues[0].Trial = 8 },
	} {
		var ev evidence
		if err := json.Unmarshal(score.Evidence, &ev); err != nil {
			t.Fatal(err)
		}
		edit(&ev)
		bad := score
		bad.Evidence, _ = json.Marshal(ev)
		if VerifyAgentSuite(ctx, q, bad) {
			t.Fatal("accepted substituted or incomplete receipts")
		}
	}
	q.CandidateVersion++
	if VerifyAgentSuite(ctx, q, score) {
		t.Fatal("replayed another candidate's score")
	}
	bad, err := a.Evaluate(ctx, q)
	if err != nil || bad.Verdict == evo.Passed || !strings.Contains(bad.Reason, "creator suite") {
		t.Fatal("missed mandatory holdout did not veto promotion", err, bad.Reason)
	}
	var otherSample evidence
	if err := json.Unmarshal(bad.Evidence, &otherSample); err != nil {
		t.Fatal(err)
	}
	otherSample.Anchor.Baseline.Run = "different-control"
	bad.Evidence, _ = json.Marshal(otherSample)
	rows[1].Score = &bad
	if a.RestoreBaseline(ctx, &resumed, rows) == nil || len(resumed.BaselineProof) > 0 {
		t.Fatal("mixed control arms after worker takeover")
	}
}

func TestAgentSuiteWeightedGainCannotWaiveOrdinaryGate(t *testing.T) {
	q := suiteRequest(t)
	plan, err := prepareTrials(t.Context(), q, false)
	if err != nil {
		t.Fatal(err)
	}
	// Displace a more important success with a less important one.
	lo, hi := plan.targeted[0].ID, plan.targeted[0].ID
	for _, c := range plan.targeted {
		if plan.creator[c.ID].Priority < plan.creator[lo].Priority {
			lo = c.ID
		}
		if plan.creator[c.ID].Priority > plan.creator[hi].Priority {
			hi = c.ID
		}
	}
	ev := evidence{Targeted: comparison{
		Baseline:  receipt{Issues: []trialIssue{{Case: lo}}},
		Candidate: receipt{Issues: []trialIssue{{Case: hi}}},
	}}
	r := plan.suiteReceipt(q, ev)
	if r.WeightBaseline <= r.WeightCandidate {
		t.Fatal("ignored owner priorities")
	}
}

func TestAgentSuiteConversationHoldoutIsolation(t *testing.T) {
	ctx := t.Context()
	q := suiteRequest(t)
	multi := evo.AgentSuiteCase{ID: "pair", Prompt: strings.Repeat("审查", 600), Followups: []string{"Check the date", "Check the owner", "What is the total?"}, Answer: "sealed output"}
	duplicate := multi
	duplicate.ID, duplicate.Followups = "copy", []string{"  CHECK the  date ", "Check   the owner", "What is the total?"}
	input := evo.AgentSuiteInput{OperationID: "create", Cases: []evo.AgentSuiteCase{multi, duplicate}}
	s, err := input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	if !DiagnosticOnly(q) {
		t.Fatal("duplicate conversation provided its own holdout")
	}
	a := New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		return controlDriver(target, ""), nil
	})
	if _, err := a.Evaluate(ctx, q); err == nil {
		t.Fatal("began candidate evaluation without an independent conversation")
	}
	if missed, err := a.DiagnoseAgentSuite(ctx, q); err != nil || missed != 2 {
		t.Fatal("diagnosis unavailable", missed, err)
	}
	input.Cases = append(input.Cases, evo.AgentSuiteCase{ID: "other", Prompt: "Check title", Answer: "sealed title"})
	s, err = input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || len(plan.targeted) == 0 || len(plan.holdout) == 0 {
		t.Fatal("grouped plan", err)
	}
	for _, train := range plan.targeted {
		for _, hidden := range plan.holdout {
			if plan.creator[train.ID].ConversationKey() == plan.creator[hidden.ID].ConversationKey() {
				t.Fatal("hidden prompt crossed into training")
			}
		}
	}
	q.Cases = request(t).Cases
	var personal eval.Case
	if err := json.Unmarshal(q.Cases[0], &personal); err != nil {
		t.Fatal(err)
	}
	personal.Input = plan.holdout[0].Input
	q.Cases[0], _ = json.Marshal(personal)
	if _, err := prepareTrials(ctx, q, false); err == nil {
		t.Fatal("mixed personal evidence disclosed creator holdout")
	}
	q.Cases = nil
	input.Cases = []evo.AgentSuiteCase{multi}
	s, err = input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	misses, err := a.TrainingFailures(ctx, q)
	if err == nil || len(misses) != 0 {
		t.Fatal("single-conversation diagnosis released training input")
	}
	text := trainingPrompt(multi)
	if len(text) > 1024 || strings.Contains(text, multi.Answer) ||
		!strings.Contains(text, "[User turn 4]") || !strings.Contains(text, multi.Followups[2]) {
		t.Fatal("turn labels, clipping or oracle separation failed")
	}
}
