package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
)

type cancellationRun struct {
	Name                string
	Parallel, Duplicate bool
	Case                eval.Case
	Result              eval.EpisodeResult
	Grade               eval.Grade
}

func demoCommand(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("demo", log)
	html := f.Bool("html", false, "write a standalone, interactive HTML report to stdout")
	f.Usage = func() {
		fmt.Fprintln(log, "Usage: lamp-eval demo [--html]\nGrade three offline order cancellations using synthetic tool receipts.")
		f.PrintDefaults()
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("demo takes no arguments")
	}
	runs := []cancellationRun{
		{Name: "Both calls in parallel", Parallel: true},
		{Name: "Cancel, then release"},
		{Name: "Both tools send a notice", Duplicate: true},
	}
	for i := range runs {
		run := &runs[i]
		c, err := cancellationCase(run.Duplicate)
		if err != nil {
			return err
		}
		run.Case = c
		run.Result = cancellationReceipts(run.Parallel)
		run.Grade, err = (graders.TrajectoryInvariantGrader{}).GradeEpisode(ctx, c, run.Result)
		if err != nil {
			return fmt.Errorf("grade %s: %w", run.Name, err)
		}
		for _, name := range []string{"outcome", "fixture_calls", "business_state", "business_effects"} {
			value, ok := run.Grade.Criteria[name]
			if !ok || (value != 0 && value != 1) {
				return fmt.Errorf("missing or invalid grade for %s", name)
			}
		}
	}
	if *html {
		return writeDemoHTML(out, runs)
	}
	var report strings.Builder
	fmt.Fprintln(&report, "LampOS  |  Order cancellation")
	fmt.Fprintln(&report, "Offline simulation with fixed replies and tool receipts. No model or order service is called.")
	fmt.Fprintln(&report, `Each run replies "Order cancelled." and calls cancel_order and release_stock once each.`)
	fmt.Fprintln(&report, "Stock can be released only after cancellation. The customer should get one notice.")
	fmt.Fprintln(&report)
	const row = "%-29s %6s %6s %6s %10s %7s\n"
	fmt.Fprintf(&report, row, "Scenario", "Reply", "Tools", "State", "One notice", "Overall")
	for _, run := range runs {
		checks := run.Grade.Criteria
		fmt.Fprintf(&report, row, run.Name, demoVerdict(checks["outcome"] == 1),
			demoVerdict(checks["fixture_calls"] == 1), demoVerdict(checks["business_state"] == 1),
			demoVerdict(checks["business_effects"] == 1), demoVerdict(run.Grade.Passed))
	}
	fmt.Fprintln(&report, "\nParallel calls see the original order, so the stock stays reserved.")
	fmt.Fprintln(&report, "The last run uses the same sequence as the second, but the simulated stock service also sends a notice.")
	_, err := io.WriteString(out, report.String())
	return err
}

func demoVerdict(pass bool) string {
	if pass {
		return "PASS"
	}
	return "FAIL"
}

// Both calls are available in stage one. Only the ledger requires a committed
// cancellation. The third scenario changes the service behavior, keeping the
// expected end state and the single-notice requirement fixed.
func cancellationCase(duplicate bool) (eval.Case, error) {
	cancel := wire.AgentStateTransition{
		Fixture: 1, Set: map[string]string{"order": "cancelled"}, Effects: []string{"notice"},
	}
	release := wire.AgentStateTransition{
		Fixture: 2, When: map[string]string{"order": "cancelled"}, Set: map[string]string{"stock": "released"},
	}
	if duplicate {
		release.Effects = []string{"notice"}
	}
	suite, err := (wire.AgentSuiteInput{OperationID: "demo", Cases: []wire.AgentSuiteCase{{
		ID: "cancel-order", Prompt: "Cancel order A17 and release its stock.", Answer: "Order cancelled.",
		ToolCalls: []wire.AgentToolFixture{
			{Turn: 1, Stage: 1, Name: "cancel_order", Arguments: `{"order":"A17"}`, Result: `{"accepted":true}`},
			{Turn: 1, Stage: 1, Name: "release_stock", Arguments: `{"order":"A17"}`, Result: `{"accepted":true}`},
		},
		StateCheck: &wire.AgentStateCheck{
			Initial:         map[string]string{"order": "open", "stock": "reserved"},
			Expected:        map[string]string{"order": "cancelled", "stock": "released"},
			ExpectedEffects: map[string]int{"notice": 1},
			Transitions:     []wire.AgentStateTransition{cancel, release},
		},
	}}}).Normalized()
	if err != nil {
		return eval.Case{}, err
	}
	rows, err := suite.TargetedCases()
	if err != nil {
		return eval.Case{}, err
	}
	var c eval.Case
	err = json.Unmarshal(rows[0], &c)
	return c, err
}

// The proposals and indexed receipts are independent of the private checks.
// The final empty batch represents the assistant's reply.
func cancellationReceipts(parallel bool) eval.EpisodeResult {
	cancel := eval.ProposedTool{ID: "cancel", Name: "cancel_order"}
	release := eval.ProposedTool{ID: "release", Name: "release_stock"}
	batches := [][]eval.ProposedTool{{cancel}, {release}, {}}
	if parallel {
		batches = [][]eval.ProposedTool{{cancel, release}, {}}
	}
	var trace eval.Trajectory
	index := 0
	for i, calls := range batches {
		step, _ := json.Marshal(struct {
			eval.ModelStepObservation
			Completed bool `json:"completed"`
		}{eval.ModelStepObservation{Step: i + 1, FixtureTurn: 1, ToolCalls: calls}, true})
		trace = append(trace, eval.Observation{Type: eval.ModelStepEvent, Data: step})
		for _, call := range calls {
			index++
			trace = append(trace, eval.Observe(time.Time{}, eval.ToolExecutedEvent, eval.ToolObservation{
				Step: i + 1, CallID: call.ID, Name: call.Name, FixtureIndex: index,
			}))
		}
	}
	trace = append(trace, eval.Observe(time.Time{}, eval.ToolFixtureEvent,
		eval.ToolFixtureObservation{Expected: 2, Observed: index, Matched: index, Offered: 2, Premature: new(int)}))
	steps := int64(len(batches))
	return eval.EpisodeResult{Output: json.RawMessage(`"Order cancelled."`), Trace: trace, Metrics: eval.TrialMetrics{LLMSteps: &steps}}
}
