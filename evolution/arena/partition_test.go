package arena

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func conversation(t *testing.T, c eval.Case) string {
	t.Helper()
	var in evo.AgentSuiteCase
	if err := json.Unmarshal(c.Input, &in); err != nil {
		t.Fatal(err)
	}
	return in.ConversationKey()
}

func hiddenGroups(t *testing.T, train, holdout []eval.Case) []string {
	t.Helper()
	var keys []string
	for _, row := range holdout {
		keys = append(keys, conversation(t, row))
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	for _, row := range train {
		if slices.Contains(keys, conversation(t, row)) {
			t.Fatal("conversation crossed training boundary")
		}
	}
	return keys
}

func personalRows(t *testing.T) []eval.Case {
	t.Helper()
	var rows []eval.Case
	for i := range 8 {
		in, err := json.Marshal(map[string]string{"scenario": "harvested", "prompt": fmt.Sprintf("Review ticket %d", i)})
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, eval.Case{ID: fmt.Sprintf("person-%d", i), Category: "harvested", Grader: "exact", Input: in, Expected: json.RawMessage(`{"answer":"pass"}`)})
	}
	return rows
}

func TestPersonalPartitionIgnoresLabelsAliasesAndOrder(t *testing.T) {
	rows := personalRows(t)
	train, holdout := SplitHoldout(rows)
	want := hiddenGroups(t, train, holdout)
	for i := range rows {
		rows[i].ID = fmt.Sprintf("new-oracle-hash-%d", i)
		rows[i].Expected = json.RawMessage(`{"answer":"changed"}`)
	}
	// Duplicate every group and vary casing and spacing in the copied text.
	for i, c := range rows {
		c.ID = fmt.Sprintf("alias-%d", i)
		c.Input = json.RawMessage(strings.Replace(string(c.Input), "Review ticket", " REVIEW    Ticket", 1))
		rows = append(rows, c)
	}
	slices.Reverse(rows)
	train, holdout = SplitHoldout(rows)
	if len(holdout) != 4 || len(train) != 12 || !slices.Equal(hiddenGroups(t, train, holdout), want) {
		t.Fatalf("relabeling moved a conversation: train=%d holdout=%d", len(train), len(holdout))
	}
	oldTrain, oldHoldout := legacyHoldout(rows)
	oldTrain[0].Input = oldHoldout[0].Input
	contaminated := slices.Concat(oldTrain, oldHoldout)
	if _, _, err := SplitPersonal(contaminated, LegacyPartition); err == nil {
		t.Fatal("continued a campaign after training saw a historical holdout")
	}
	for i := range rows {
		rows[i].Input = rows[0].Input
	}
	if _, _, err := SplitPersonal(rows, ConversationPartition); err == nil {
		t.Fatal("one repeated question supplied its own holdout")
	}
}

func partitionEngine() *Engine {
	return New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
		driver := controlDriver(target, "")
		return episodeFunc(func(ctx context.Context, q eval.EpisodeRequest) (eval.EpisodeResult, error) {
			r, err := driver.RunEpisode(ctx, q)
			if target.AgentVersion == 1 && (strings.HasPrefix(q.CaseID, "person-") || strings.HasPrefix(q.CaseID, "suite-")) {
				r.Output = json.RawMessage(`"miss"`)
			}
			return r, err
		}), nil
	})
}

func unmark(t *testing.T, s evo.Scorecard) evo.Scorecard {
	t.Helper()
	var ev evidence
	if err := json.Unmarshal(s.Evidence, &ev); err != nil {
		t.Fatal(err)
	}
	ev.TrainingPartition = ""
	ev.Subject = ""
	s.Evidence, _ = json.Marshal(ev)
	return s
}

func TestPersonalHoldoutBindsLegacyOrCurrentPartitionAndAnswer(t *testing.T) {
	for _, partition := range []string{LegacyPartition, ConversationPartition} {
		q := request(t)
		q.TrainingPartition = partition
		q.Cases = nil
		for _, row := range personalRows(t) {
			raw, _ := json.Marshal(row)
			q.Cases = append(q.Cases, raw)
		}
		s, err := partitionEngine().Evaluate(t.Context(), q)
		if err != nil || s.Verdict != evo.Passed {
			t.Fatal("fixture failed", err, s.Reason)
		}
		other := LegacyPartition
		if partition == LegacyPartition {
			s = unmark(t, s)
			other = ConversationPartition
		}
		if !VerifyPersonalHoldout(q.Cases, partition, s, q) || VerifyPersonalHoldout(q.Cases, other, s, q) || VerifyPersonalHoldout(q.Cases, "unknown", s, q) {
			t.Fatal("receipt not bound to its partition", partition)
		}
		another := q
		another.CandidateVersion++
		if partition == ConversationPartition && VerifyPersonalHoldout(q.Cases, partition, s, another) {
			t.Fatal("attached a positive score to an unmeasured candidate")
		}
		q.Cases[0] = json.RawMessage(strings.Replace(string(q.Cases[0]), "pass", "changed", 1))
		if VerifyPersonalHoldout(q.Cases, partition, s, q) {
			t.Fatal("reused a score after changing an oracle")
		}
	}
}

func TestCreatorPartitionAndLastTurnOracle(t *testing.T) {
	ctx, q := t.Context(), suiteRequest(t)
	q.TrainingPartition = ConversationPartition
	input := evo.AgentSuiteInput{OperationID: "suite"}
	for i := range 5 {
		input.Cases = append(input.Cases, evo.AgentSuiteCase{
			ID: fmt.Sprintf("item-%d", i), Prompt: "Review ticket", Followups: []string{fmt.Sprintf("Give decision for %d", i)}, Answer: "pass",
		})
	}
	suite, err := input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &suite
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		t.Fatal(err)
	}
	hidden := hiddenGroups(t, plan.targeted, plan.holdout)
	if len(hidden) != 1 {
		t.Fatal("expected one hidden conversation")
	}
	a := partitionEngine()
	score, err := a.Evaluate(ctx, q)
	if err != nil || !VerifyAgentSuite(ctx, q, score) {
		t.Fatal("initial score", err, score.Reason)
	}
	// Alter only the final expected answer of the holdout. Its assignment
	// stays fixed, while its original score and control proof become invalid.
	for i, c := range input.Cases {
		if c.ConversationKey() == hidden[0] {
			input.Cases[i].Answer = "sealed replacement"
		}
	}
	revised, err := input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &revised
	if VerifyAgentSuite(ctx, q, score) || a.RestoreBaseline(ctx, &q, []evo.Candidate{{Version: q.CandidateVersion, Score: &score}}) == nil || q.BaselineProof != nil {
		t.Fatal("old receipt authorized a changed oracle")
	}
	for i := range input.Cases {
		input.Cases[i].ID = fmt.Sprintf("renamed-%d", i)
		dup := input.Cases[i]
		dup.Prompt = "   review   TICKET "
		dup.ID = fmt.Sprintf("duplicate-%d", i)
		input.Cases = append(input.Cases, dup)
	}
	slices.Reverse(input.Cases)
	revised, err = input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	plan, err = prepareTrials(ctx, q, false)
	if err != nil || !slices.Equal(hidden, hiddenGroups(t, plan.targeted, plan.holdout)) {
		t.Fatal("assignment changed under aliases", err)
	}
	examples, err := a.TrainingFailures(ctx, q)
	if err != nil || len(examples) != 4 {
		t.Fatalf("duplicate examples exposed: n=%d err=%v", len(examples), err)
	}
	for _, raw := range examples {
		if strings.Contains(string(raw), "sealed replacement") || strings.Contains(string(raw), plan.creator[plan.holdout[0].ID].Followups[0]) {
			t.Fatal("held-out last turn or answer reached the architect")
		}
	}
}

func TestSmallPersonalSetStillBindsItsScoredSubject(t *testing.T) {
	for n := 1; n <= 3; n++ {
		q := request(t)
		q.Cases = nil
		for _, row := range personalRows(t)[:n] {
			raw, _ := json.Marshal(row)
			q.Cases = append(q.Cases, raw)
		}
		card, err := partitionEngine().Evaluate(t.Context(), q)
		if err != nil || !VerifyPersonalHoldout(q.Cases, ConversationPartition, card, q) {
			t.Fatalf("n=%d did not verify: %v", n, err)
		}
		for _, substitute := range []func(*evo.ArenaRequest){
			func(v *evo.ArenaRequest) { v.AgentID = "another" },
			func(v *evo.ArenaRequest) { v.CampaignID = "another-campaign" },
			func(v *evo.ArenaRequest) { v.CandidateVersion++ },
			func(v *evo.ArenaRequest) { v.BaselineVersion++ },
		} {
			other := q
			substitute(&other)
			if VerifyPersonalHoldout(q.Cases, ConversationPartition, card, other) {
				t.Fatal("replayed another subject's score")
			}
		}
	}
}

func TestLegacySuiteRestoresOnlyWithItsPinnedPartition(t *testing.T) {
	q := suiteRequest(t)
	for i := range q.AgentSuite.Cases {
		q.AgentSuite.Cases[i].Answer = "pass"
	}
	s, err := (evo.AgentSuiteInput{OperationID: "suite", Cases: q.AgentSuite.Cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	q.AgentSuite = &s
	q.TrainingPartition = LegacyPartition
	a := partitionEngine()
	score, err := a.Evaluate(t.Context(), q)
	if err != nil || score.Verdict != evo.Passed {
		t.Fatal(err, score.Reason)
	}
	score = unmark(t, score)
	cs := []evo.Candidate{{Version: q.CandidateVersion, Score: &score}}
	if !VerifyAgentSuite(t.Context(), q, score, cs...) || a.RestoreBaseline(t.Context(), &q, cs) != nil || len(q.BaselineProof) == 0 {
		t.Fatal("clean historical proof no longer verifies")
	}
	q.TrainingPartition = ConversationPartition
	if VerifyAgentSuite(t.Context(), q, score, cs...) || a.RestoreBaseline(t.Context(), &q, cs) == nil || q.BaselineProof != nil {
		t.Fatal("accepted a legacy proof under a new partition")
	}
}
