package rollout

import (
	"errors"
	"math"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestConversationReasonGates(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 10, MaxFrictionRateDelta: .1}
	type arm = wire.ConversationFeedbackCohort
	// Equal aggregate friction, with a candidate gaining on one reason
	// while losing on another. The denominator is all runs in that arm.
	for _, tc := range []struct {
		base, candidate arm
		want            string
		reason          api.FeedbackReason
	}{
		{arm{SlowResponse: 2}, arm{WrongTool: 2}, wire.RolledBack, api.FeedbackWrongTool},
		{arm{WrongTool: 2}, arm{MissedContext: 2}, wire.RolledBack, api.FeedbackMissedContext},
		{arm{MissedContext: 2}, arm{IncompleteTask: 2}, wire.RolledBack, api.FeedbackIncompleteTask},
		{arm{IncompleteTask: 2}, arm{IncorrectAnswer: 2}, wire.RolledBack, api.FeedbackIncorrectAnswer},
		{arm{Unclassified: 2}, arm{SlowResponse: 2}, wire.RolledBack, api.FeedbackSlowResponse},
		{arm{SlowResponse: 2}, arm{WrongTool: 1}, wire.CanaryActive, ""},
		{arm{WrongTool: 2}, arm{WrongTool: 1, Unclassified: 1}, wire.Promoted, ""},
	} {
		data := Conversations{
			Baseline: Cohort{Runs: 10, FrictionRuns: 2}, Candidate: Cohort{Runs: 10, FrictionRuns: 2},
			Feedback: &wire.ConversationFeedbackTrial{Baseline: tc.base, Candidate: tc.candidate},
		}
		got, err := data.Decide(p, nil, true)
		if err != nil || got.Status != tc.want || got.Regression != tc.reason {
			t.Fatalf("feedback %+v: got %+v, %v", data.Feedback, got, err)
		}
	}
}

func TestConversationEvidenceAndPending(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 10, MaxFrictionRateDelta: .05, StatisticalGate: true}
	same := Cohort{Runs: 5000, FrictionRuns: 1000}
	data := Conversations{Baseline: same, Candidate: same, Feedback: &wire.ConversationFeedbackTrial{}}
	check := func(want string) {
		t.Helper()
		if v, err := data.Decide(p, nil, true); err != nil || v.Status != want {
			t.Fatalf("got %+v %v, want %s", v, err, want)
		}
	}
	check(wire.Promoted)
	data.Pending = true
	check(wire.CanaryActive)
	data.Feedback.Candidate.IncorrectAnswer = 1000
	check(wire.RolledBack) // Backlog cannot suppress an observed regression.
	data.Pending = false
	data.Feedback.Candidate.IncorrectAnswer = 250
	check(wire.CanaryActive) // Exactly at the margin, too little evidence to promote.
	data.Feedback.Candidate.IncorrectAnswer = 1
	check(wire.Promoted)
	// An event-only suite does not require a chat minimum, but a category
	// spike still vetoes it. A mixed suite needs both sets of observations.
	b := wire.BriefingCohort{TrueNegatives: 5000}
	briefings := &wire.BriefingTrial{RequiresSuppress: true, Baseline: b, Candidate: b}
	data.Feedback.Candidate.IncorrectAnswer = 1000
	for _, chat := range []bool{false, true} {
		got, err := data.Decide(p, briefings, chat)
		if err != nil || got.Status != wire.RolledBack || got.Regression != api.FeedbackIncorrectAnswer {
			t.Fatalf("briefings and chat=%v: %+v, %v", chat, got, err)
		}
	}
	for _, counts := range []wire.ConversationFeedbackCohort{
		{WrongTool: -1}, {Unclassified: -1}, {WrongTool: 1000, Unclassified: 1},
		{IncorrectAnswer: math.MaxInt64, SlowResponse: 1},
	} {
		data.Feedback.Baseline = counts
		if _, err := data.Decide(p, nil, true); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("accepted inconsistent feedback %+v", counts)
		}
	}
}
