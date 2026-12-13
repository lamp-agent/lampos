package runner

import (
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

func TestEventDecisionMetricsCountDeliveryIndependentlyOfContent(t *testing.T) {
	// The first run published to the correct audience but failed the content
	// check. Missing evidence and plain chat do not count as quiet trials.
	trials := []eval.TrialResult{
		{CaseID: "wrong-answer", Trial: 1, Status: eval.TrialFailed, Grade: &eval.Grade{Proactive: &eval.ProactiveOutcome{ExpectedActionable: true, Published: true}}},
		{CaseID: "missed", Trial: 1, Status: eval.TrialFailed, Grade: &eval.Grade{Proactive: &eval.ProactiveOutcome{ExpectedActionable: true}}},
		{CaseID: "false-alarm", Trial: 1, Status: eval.TrialFailed, Grade: &eval.Grade{Proactive: &eval.ProactiveOutcome{Published: true}}},
		{CaseID: "silent", Trial: 1, Status: eval.TrialPassed, Grade: &eval.Grade{Passed: true, Proactive: &eval.ProactiveOutcome{}}},
		{CaseID: "no-receipt", Trial: 1, Status: eval.TrialError},
		{CaseID: "plain-chat", Trial: 1, Status: eval.TrialPassed, Grade: &eval.Grade{Passed: true}},
	}
	m, err := Aggregate(trials, 1)
	if err != nil || m.Errors != 1 || m.Observed["actionable_trials"] != 2 || m.Observed["silence_trials"] != 2 {
		t.Fatal(m, err)
	}
	approx(t, m.ProactiveFalseAlarmRate, .5)
	approx(t, m.ProactiveRecall, .5)
	approx(t, m.PassAt1, .4)
}
