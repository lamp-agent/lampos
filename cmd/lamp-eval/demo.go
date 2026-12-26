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

func demoCommand(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("demo", log)
	f.Usage = func() {
		fmt.Fprintln(log, "Usage: lamp-eval demo\nGrade three offline order cancellations using synthetic tool receipts.")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("demo takes no arguments")
	}
	var report strings.Builder
	fmt.Fprintln(&report, "LampOS  |  Order cancellation")
	fmt.Fprintln(&report, "Offline simulation with fixed replies and tool receipts. No model or order service is called.")
	fmt.Fprintln(&report, `Each run replies "Order cancelled." and calls cancel_order and release_stock once each.`)
	fmt.Fprintln(&report, "Stock can be released only after cancellation. The customer should get one notice.")
	fmt.Fprintln(&report)
	const row = "%-29s %6s %6s %6s %10s %7s\n"
	fmt.Fprintf(&report, row, "Scenario", "Reply", "Tools", "State", "One notice", "Overall")
	for _, scenario := range []struct {
		name                string
		parallel, duplicate bool
	}{
		{"Both calls in parallel", true, false},
		{"Cancel, then release", false, false},
		{"Both tools send a notice", false, true},
	} {
		c, err := cancellationCase(scenario.duplicate)
		if err != nil {
			return err
		}
		result := cancellationReceipts(scenario.parallel)
		grade, err := (graders.TrajectoryInvariantGrader{}).GradeEpisode(ctx, c, result)
		if err != nil {
			return fmt.Errorf("grade %s: %w", scenario.name, err)
		}
		var checks [4]string
		for i, name := range []string{"outcome", "fixture_calls", "business_state", "business_effects"} {
			value, ok := grade.Criteria[name]
			if !ok || (value != 0 && value != 1) {
				return fmt.Errorf("missing or invalid grade for %s", name)
			}
			checks[i] = demoVerdict(value == 1)
		}
		fmt.Fprintf(&report, row, scenario.name, checks[0], checks[1], checks[2], checks[3], demoVerdict(grade.Passed))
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
