package gateway

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/redaction"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
)

type oneCreatorCase struct{ c eval.Case }

// The preferred endpoint can differ from the one that returned the answer.
// A single model identifier is meaningful only for a homogeneous episode.
type creatorTrialModels struct {
	mu        sync.Mutex
	steps     int64
	selection providers.ChatSelection
	replayed  int
}

func (m *creatorTrialModels) observe(selection providers.ChatSelection) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.replayed += selection.ReplayedBatches
	selection.ReplayedBatches = 0
	if m.steps == 0 {
		m.selection = selection
	} else if m.selection != selection {
		m.selection = providers.ChatSelection{}
	}
	m.steps++
}

func (m *creatorTrialModels) attribute(r *wire.AgentEvalCaseResult, mode string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r.ContinuationMode = mode
	if m.steps != r.Steps || r.Steps == 0 {
		return
	}
	if mode != "" {
		n := m.replayed
		r.ReplayedBatches = &n
	}
	if label, truncated := evalJobSnippet(m.selection.Model, 256); !truncated && label != "" && label == m.selection.Model {
		r.Model, r.ReasoningEffort = label, m.selection.ReasoningEffort
	}
}

func (l oneCreatorCase) Load(context.Context, string) ([]eval.Case, error) {
	return []eval.Case{l.c}, nil
}

// Keep tool dispatch unreachable even if a provider emits an unsolicited
// tool request, or a future deployment changes the default profile.
type textTrialModel struct{ provider providers.ChatProvider }

func (m textTrialModel) Complete(ctx context.Context, req providers.ChatRequest) (providers.ChatResult, error) {
	if len(req.Tools) != 0 {
		return providers.ChatResult{}, api.ErrForbidden
	}
	r, err := m.provider.Complete(ctx, req)
	if len(r.Message.ToolCalls) != 0 {
		return providers.ChatResult{Usage: r.Usage}, api.ErrForbidden
	}
	return r, err
}

func (m textTrialModel) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if len(req.Tools) != 0 {
		return api.ErrForbidden
	}
	return m.provider.Stream(ctx, req, func(d providers.ChatDelta) error {
		if len(d.Tools) != 0 || len(d.ReadyTools) != 0 || len(d.ToolCalls) != 0 {
			if d.Usage != nil {
				if err := emit(providers.ChatDelta{Usage: d.Usage}); err != nil {
					return err
				}
			}
			return api.ErrForbidden
		}
		return emit(d)
	})
}

// A fresh native driver creates a new in-memory registry, Dot and session for
// each case. Do not pass production stores, plugins, artifact clients, secrets,
// skills, MCP, browser or computer adapters to this harness.
func (s *service) runCreatorTrial(ctx context.Context, clients *clients, c evalCaseClaim, snap registry.Snapshot, selected eval.Case) (result wire.AgentEvalCaseResult) {
	start := time.Now()
	var cost creatorTrialCost
	var models creatorTrialModels
	// An attempt can incur provider charges even when a cancellation or a
	// takeover fences its result. Keep it distinct from the committed report.
	ctx, span := telemetry.Start(ctx, "lamp.eval.creator_attempt",
		telemetry.Run(c.id), telemetry.Agent(c.agent), telemetry.Version(c.agentVersion),
		attribute.Int("lamp.eval.case_index", c.index), attribute.Int("lamp.eval.attempt", c.attempts),
		attribute.Int64("lamp.eval.lease_epoch", c.epoch))
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.String("lamp.eval.attempt_result", result.Status),
				attribute.Int64("lamp.eval.steps", result.Steps), attribute.Int64("lamp.eval.priced_steps", cost.priced))
			if cost.priced > 0 {
				span.SetAttributes(attribute.Int64("lamp.eval.known_cost_micros", cost.micros))
			}
		}
		telemetry.End(span, ctx.Err())
	}()
	bad := func(code string) wire.AgentEvalCaseResult {
		return wire.AgentEvalCaseResult{ID: selected.ID, Status: "ERROR", ErrorCode: code, ElapsedMS: float64(time.Since(start)) / float64(time.Millisecond)}
	}
	snap.Binding = registry.Binding{}
	profiles := s.config.Profiles
	test := c.suite.Cases[c.index]
	hasTools := test.ChecksTools()
	briefing := test.EventPayload != ""
	var mode string
	if hasTools {
		mode = s.toolContinuationMode
		if mode == "" {
			mode = continuationDisabled
		}
		if err := agenteval.ValidateFixtureTools(snap, profiles, test.ToolCalls, len(test.Followups)+1, test.ExpectNoToolCalls); err != nil {
			return bad("tool_configuration_invalid")
		}
	}
	disabled := false
	for _, p := range []*ProfileSettings{&profiles.Primary, &profiles.Worker} {
		if !hasTools {
			p.Tools = []string{}
		}
		p.Skills = []string{}
		p.Computer, p.Code = &disabled, &disabled
	}
	check := func(ctx context.Context) error { return s.evalLeaseValid(ctx, c) }
	ledger := s.trialLedger(c)
	// A suppressed briefing charges its local decision exactly once.
	ledger.fixtureTools = hasTools || briefing
	opts := TrialOptions{
		Storage: "hermetic", Profiles: profiles,
		Chat: func(ctx context.Context, role providers.Role) (providers.ChatProvider, error) {
			if err := check(ctx); err != nil {
				return nil, err
			}
			chat, err := clients.registry.ObserveChatSelection(role, clients.chat, models.observe)
			if err != nil {
				return nil, err
			}
			if hasTools || briefing {
				return chat, nil
			}
			return textTrialModel{provider: chat}, nil
		},
		ModelForRole: func(role providers.Role) string {
			t, err := clients.registry.Resolve(role, func(t providers.Target) bool { return clients.chat[t.Name] != nil })
			if err != nil {
				return ""
			}
			return t.Endpoint.Model
		},
	}
	opts = agenteval.WithAgent(opts, &snap, nil, check, nil)
	opts = agenteval.ExecutionOptions(opts, nil, mode)
	driver, err := NewTrialDriver(agenteval.CreatorOptions(opts, ledger, s.config.Quota, cost.add))
	if err != nil {
		return bad("driver_unavailable")
	}
	report, err := runner.Run(ctx, runner.Options{
		AgentTarget: eval.AgentTarget{AgentID: c.agent, AgentVersion: c.agentVersion},
		Mode:        "agent-api", Suite: "creator", K: 1, Concurrency: 1,
	}, oneCreatorCase{selected}, driver, graders.Pipeline{})
	if (err != nil && ctx.Err() == nil) || len(report.Variants) != 1 || len(report.Variants[0].Trials) != 1 {
		if ctx.Err() != nil {
			return bad("case_timeout")
		}
		return bad("trial_failed")
	}
	trial := report.Variants[0].Trials[0]
	r := wire.AgentEvalCaseResult{ID: selected.ID, Status: string(trial.Status)}
	m := trial.Episode.Metrics
	r.InputTokens, r.CachedTokens, r.OutputTokens = m.PromptTokens, m.CachedPromptTokens, m.CompletionTokens
	if m.ElapsedMS != nil {
		r.ElapsedMS = *m.ElapsedMS
	}
	if m.LLMSteps != nil {
		r.Steps = *m.LLMSteps
	}
	r.CostMicros = cost.total(r.Steps)
	models.attribute(&r, mode)
	if briefing {
		for _, event := range trial.Episode.Trace {
			if event.Type != eval.EventDecisionEvent {
				continue
			}
			var decision eval.EventDecisionObservation
			if r.EventDecision != "" || json.Unmarshal(event.Data, &decision) != nil || !wire.ValidEventDecision(decision.Decision) {
				r.Status, r.ErrorCode, r.EventDecision = "ERROR", "incomplete_trajectory", ""
				return r
			}
			r.EventDecision = decision.Decision
		}
		if (trial.Status == eval.TrialPassed || trial.Status == eval.TrialFailed) && r.EventDecision == "" {
			r.Status, r.ErrorCode = "ERROR", "incomplete_trajectory"
			return r
		}
	}
	// An interrupted runner still returns measured steps. Preserve them,
	// never the intermediate answer of an unfinished conversation.
	if trial.Status != eval.TrialPassed && trial.Status != eval.TrialFailed {
		r.Status, r.ErrorCode = "ERROR", "trial_failed"
		switch {
		case ctx.Err() != nil:
			r.ErrorCode = "case_timeout"
		case ledger.exhausted.Load():
			r.ErrorCode = "quota_exceeded"
		case strings.HasPrefix(trial.Error, "grader"):
			r.ErrorCode = "grading_failed"
		}
		return r
	}
	var output string
	if json.Unmarshal(trial.Episode.Output, &output) != nil {
		r.Status, r.ErrorCode = "ERROR", "invalid_output"
		return r
	}
	if hasTools && !recordFixtureCounts(&r, test, trial.Episode.Trace) || !recordCreatorGrade(&r, test, trial.Grade, output) {
		r.Status, r.ErrorCode = "ERROR", "incomplete_trajectory"
		r.ToolCallsExpected, r.ToolCallsObserved, r.ToolCallsMatched, r.ToolCallsPremature = nil, 0, 0, nil
		return r
	}
	// Grade the full response before redaction. Never persist the trajectory,
	// source prompt, reference answer, tool arguments or raw provider errors.
	for _, re := range s.evalRedactions {
		output = re.ReplaceAllLiteralString(output, "[redacted]")
	}
	r.Output, r.Truncated = evalJobSnippet(output, 4096)
	return r
}

// Extract counts only from an already graded trial. Missing observations
// cannot stand for zero, even when every expected counter is zero.
func recordFixtureCounts(r *wire.AgentEvalCaseResult, test wire.AgentSuiteCase, trace eval.Trajectory) bool {
	var raw json.RawMessage
	for _, event := range trace {
		if event.Type == eval.ToolFixtureEvent {
			if raw != nil || event.Data == nil {
				return false
			}
			raw = event.Data
		}
	}
	s := eval.ToolFixtureObservation{Expected: -1, Observed: -1, Matched: -1}
	staged := wire.HasToolStages(test.ToolCalls)
	if json.Unmarshal(raw, &s) != nil || s.Expected != len(test.ToolCalls) || s.Observed < 0 ||
		s.Matched < 0 || s.Matched > min(s.Observed, s.Expected) ||
		(test.ExpectNoToolCalls || staged) && s.Offered <= 0 ||
		!agenteval.ValidPrematureCount(test, s.Premature, s.Observed-s.Matched) {
		return false
	}
	r.ToolCallsExpected, r.ToolCallsObserved, r.ToolCallsMatched = &s.Expected, s.Observed, s.Matched
	r.ToolCallsPremature = s.Premature
	return true
}

// Keep model measurements on a broken trajectory, but publish the grading
// evidence only as a complete set. In particular a valid intermediate check
// cannot mask a missing final answer verdict.
func recordCreatorGrade(r *wire.AgentEvalCaseResult, test wire.AgentSuiteCase, grade *eval.Grade, output string) bool {
	if grade == nil || (r.Status != "PASSED" && r.Status != "FAILED") || grade.Passed != (r.Status == "PASSED") {
		return false
	}
	next := *r
	order, measured := grade.Criteria["fixture_order"]
	if measured != wire.HasToolStages(test.ToolCalls) || measured != (r.ToolCallsPremature != nil) {
		return false
	}
	if measured {
		expected := len(test.ToolCalls)
		matched := r.ToolCallsMatched == expected && r.ToolCallsObserved == expected
		if (order != 0 && order != 1) || (order == 1) != (*r.ToolCallsPremature == 0) ||
			(grade.Criteria["fixture_calls"] == 1) != matched || order == 0 && matched {
			return false
		}
	}
	if !recordTurnChecks(&next, test.TurnChecks, grade) || !recordAnswerSchema(&next, test, grade) {
		return false
	}
	// The creator trajectory has a closed set of obligations. A failure
	// needs at least one measured miss, including when the schema passed.
	if len(test.TurnChecks) != 0 || test.Grader == "json_schema" || test.ChecksTools() {
		passed := len(next.FailedTurns) == 0
		for _, check := range [...]struct {
			name     string
			required bool
		}{
			{"outcome", true},
			{"fixture_calls", test.ChecksTools()},
			{"business_state", test.StateCheck != nil},
			{"business_effects", test.StateCheck != nil},
			{"max_steps", test.MaxSteps > 0},
			{"event_decision", test.EventPayload != ""},
		} {
			value, present := grade.Criteria[check.name]
			if present != check.required || (present && value != 0 && value != 1) {
				return false
			}
			if present && value == 0 {
				passed = false
			}
		}
		if passed != grade.Passed {
			return false
		}
	}
	if test.StateCheck != nil {
		state, effects := grade.Criteria["business_state"] == 1, grade.Criteria["business_effects"] == 1
		next.StateMatched, next.EffectsMatched = &state, &effects
	} else {
		_, state := grade.Criteria["business_state"]
		_, effects := grade.Criteria["business_effects"]
		if state || effects {
			return false
		}
	}
	if !grade.Passed {
		next.ErrorCode = creatorGradeFailure(test, grade, output)
		if next.ErrorCode == "incomplete_trajectory" {
			return false
		}
	}
	if !agenteval.ValidCreatorChecks(test, next) {
		return false
	}
	*r = next
	return true
}

// A schema match describes the full final answer. It cannot be inferred
// from the overall result or recomputed from a redacted output snippet.
func recordAnswerSchema(r *wire.AgentEvalCaseResult, test wire.AgentSuiteCase, grade *eval.Grade) bool {
	if grade == nil {
		return false
	}
	check, observed := grade.Criteria["json_schema"]
	if test.Grader != "json_schema" {
		return !observed
	}
	outcome, hasOutcome := grade.Criteria["outcome"]
	if !observed || !hasOutcome || check != outcome || (check != 0 && check != 1) ||
		(check == 0 && (grade.Passed || r.Status == "PASSED")) {
		return false
	}
	match := check == 1
	r.JSONSchemaMatched = &match
	return true
}

// Only persist the checked turn numbers and their verdicts. A missing grade
// is an infrastructure error, never a successful answer or a negative label.
func recordTurnChecks(r *wire.AgentEvalCaseResult, checks []wire.AgentTurnCheck, grade *eval.Grade) bool {
	if grade == nil {
		return false
	}
	reported := 0
	for name := range grade.Criteria {
		if strings.HasPrefix(name, "turn_check_") {
			reported++
		}
	}
	total, present := grade.Criteria["turn_checks"]
	if reported != len(checks) || present != (len(checks) != 0) {
		return false
	}
	if len(checks) == 0 {
		return true
	}
	var checked, failed []int
	for _, check := range checks {
		v, ok := grade.Criteria["turn_check_"+strconv.Itoa(check.Turn)]
		if !ok || (v != 0 && v != 1) {
			return false
		}
		checked = append(checked, check.Turn)
		if v == 0 {
			failed = append(failed, check.Turn)
		}
	}
	if len(failed) == 0 && total != 1 || len(failed) != 0 && (total != 0 || grade.Passed || r.Status == "PASSED") {
		return false
	}
	r.CheckedTurns, r.FailedTurns = checked, failed
	return true
}

// Expose only fixed diagnoses. Judge evidence, reference answers, provider
// errors and raw traces can contain private material. The grader remains the
// sole authority for PASSED/FAILED and whether the step invariant was met.
func creatorGradeFailure(test wire.AgentSuiteCase, grade *eval.Grade, output string) string {
	if test.EventPayload != "" {
		if grade == nil {
			return "incomplete_trajectory"
		}
		if matched, ok := grade.Criteria["event_decision"]; !ok {
			return "incomplete_trajectory"
		} else if matched == 0 {
			return "event_decision_mismatch"
		}
	}
	if test.ChecksTools() {
		if grade == nil {
			return "incomplete_trajectory"
		}
		matched, hasCalls := grade.Criteria["fixture_calls"]
		outcome, hasOutcome := grade.Criteria["outcome"]
		if !hasCalls || !hasOutcome {
			return "incomplete_trajectory"
		}
		if matched == 0 {
			if outcome == 0 {
				return "tool_and_answer_mismatch"
			}
			return "tool_calls_mismatch"
		}
		if test.StateCheck != nil && (grade.Criteria["business_state"] == 0 || grade.Criteria["business_effects"] == 0) {
			return "business_outcome_mismatch"
		}
	}
	if test.MaxSteps > 0 {
		if grade == nil {
			return "incomplete_trajectory"
		}
		steps, hasSteps := grade.Criteria["max_steps"]
		outcome, hasOutcome := grade.Criteria["outcome"]
		if !hasSteps || !hasOutcome {
			return "incomplete_trajectory"
		}
		if steps == 0 {
			if outcome == 0 {
				return "answer_and_step_limit"
			}
			return "step_limit_exceeded"
		}
	}
	if len(test.TurnChecks) != 0 {
		if grade == nil {
			return "incomplete_trajectory"
		}
		if outcome, ok := grade.Criteria["outcome"]; !ok {
			return "incomplete_trajectory"
		} else if outcome == 1 && grade.Criteria["turn_checks"] == 0 {
			return "turn_checks_mismatch"
		}
	}
	switch test.Grader {
	case "contains":
		return "required_text_missing"
	case "json_schema":
		if !wire.ValidAnswerJSON(output) {
			return "invalid_json_output"
		}
		return "json_schema_mismatch"
	case "json_equal":
		if !wire.ValidAnswerJSON(output) {
			return "invalid_json_output"
		}
	}
	return "answer_mismatch"
}

func evalJobSnippet(value string, limit int) (string, bool) {
	value = redaction.RedactSecretsAndPII(strings.ReplaceAll(value, "\x00", ""))
	if len(value) <= limit {
		return value, false
	}
	for !utf8.RuneStart(value[limit]) {
		limit--
	}
	return value[:limit], true
}
