// Package eval defines reproducible trajectory and sandbox grading contracts.
package eval

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

type Case struct {
	ID       string          `json:"id"`
	Revision int             `json:"revision,omitempty"`
	Category string          `json:"category,omitempty"`
	Grader   string          `json:"grader,omitempty"`
	Input    json.RawMessage `json:"input"`
	Expected json.RawMessage `json:"expected"`
}

type Observation struct {
	At   time.Time       `json:"at,omitzero"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data,omitempty"`
}

type Trajectory []Observation

// SecurityCounts records observed rejection checks in a security grading case.
// Counts describe asserted actions, including any action that was allowed.
type SecurityCounts struct {
	Attempted int64 `json:"attempted"`
	Blocked   int64 `json:"blocked"`
}

// ProactiveOutcome compares the case oracle with an observed delivery decision.
type ProactiveOutcome struct {
	ExpectedActionable bool `json:"expected_actionable"`
	Published          bool `json:"published"`
}

type Grade struct {
	Passed     bool               `json:"passed"`
	Score      float64            `json:"score"`
	Evidence   string             `json:"evidence"`
	Criteria   map[string]float64 `json:"criteria,omitempty"`
	Rationales map[string]string  `json:"rationales,omitempty"`
	Usage      *providers.Usage   `json:"usage,omitempty"`
	JudgeModel string             `json:"judge_model,omitempty"`
	JudgeCalls int                `json:"judge_calls,omitempty"`
	Security   *SecurityCounts    `json:"security,omitempty"`
	Proactive  *ProactiveOutcome  `json:"proactive,omitempty"`
}

type EvalSuite interface {
	Name() string
	Cases(context.Context) ([]Case, error)
}

type TrajectoryGrader interface {
	Grade(context.Context, Case, Trajectory) (Grade, error)
}

type SandboxStateVerifier interface {
	Verify(context.Context, api.Scope, string, Case) (Grade, error)
}

type LLMJudge interface {
	Judge(context.Context, Case, Trajectory) (Grade, error)
}

type Metrics struct {
	TTFT, TTFA            *time.Duration
	EndToEnd              time.Duration
	Completed, Successful uint64
}

func (m Metrics) TaskSuccessRate() (float64, bool) {
	if m.Completed == 0 {
		return 0, false
	}
	return float64(m.Successful) / float64(m.Completed), true
}
