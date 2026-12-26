package agenteval

import (
	"encoding/json"
	"errors"
	"slices"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

var ErrUnavailable = errors.New("evaluation service unavailable")

// The worker commits the suite in order. Refuse to join a result to the
// wrong case, even if its decision would happen to agree with that oracle.
func ProjectEvalEventMetrics(job *wire.AgentEvalJob, raw []byte) error {
	suite := wire.AgentSuite{AgentSuiteRef: wire.AgentSuiteRef{
		Version: job.SuiteVersion, Digest: job.SuiteSHA256, CaseCount: job.Total,
	}}
	if json.Unmarshal(raw, &suite.Cases) != nil || suite.Validate() != nil ||
		len(job.Cases) != job.Completed || job.Completed > job.Total {
		return ErrUnavailable
	}
	var m wire.AgentEvalEventMetrics
	var passed, failed, errored int
	for i, test := range suite.Cases {
		event := test.EventPayload != ""
		if event {
			m.Total++
		}
		if i >= job.Completed {
			if event {
				m.Pending++
			}
			continue
		}
		r := &job.Cases[i]
		if r.ID != test.ID || !event && r.EventDecision != "" || !ValidCreatorChecks(test, *r) {
			return ErrUnavailable
		}
		switch r.Status {
		case "PASSED":
			passed++
		case "FAILED":
			failed++
		case "ERROR":
			// Older workers recorded turn checks before validating the final
			// answer. An aborted grade never supplies a usable partial verdict.
			r.CheckedTurns, r.FailedTurns = nil, nil
			errored++
		default:
			return ErrUnavailable
		}
		if !event {
			continue
		}
		// A legacy result may have no usable receipt. Never infer a decision
		// from output, the overall grade or a diagnostic string.
		if !wire.ValidEventDecision(r.EventDecision) {
			r.EventDecision = ""
		}
		published := r.EventDecision == "publish"
		correct := published != test.ExpectSuppressed
		switch {
		case r.Status == "ERROR":
			m.Errors++
		case r.EventDecision == "" || r.Status == "PASSED" && !correct ||
			r.ErrorCode == "event_decision_mismatch" && correct:
			m.Unknown++
		case test.ExpectSuppressed && published:
			m.FalsePositives++
		case test.ExpectSuppressed:
			m.TrueNegatives++
		case published:
			m.TruePositives++
		default:
			m.FalseNegatives++
		}
	}
	if passed != job.Passed || failed != job.Failed || errored != job.Errors {
		return ErrUnavailable
	}
	if m.Total > 0 {
		positive := m.TruePositives + m.FalseNegatives
		m.Recall = evalEventRate(m.TruePositives, positive)
		m.MissRate = evalEventRate(m.FalseNegatives, positive)
		m.FalsePositiveRate = evalEventRate(m.FalsePositives, m.FalsePositives+m.TrueNegatives)
		job.EventMetrics = &m
	}
	return nil
}

func ValidPrematureCount(test wire.AgentSuiteCase, count *int, unmatched int) bool {
	if count == nil {
		return !wire.HasToolStages(test.ToolCalls)
	}
	if *count == 0 {
		return wire.HasToolStages(test.ToolCalls)
	}
	return *count > 0 && *count <= unmatched && slices.ContainsFunc(test.ToolCalls, func(f wire.AgentToolFixture) bool {
		return f.Stage > 1
	})
}

func validToolCounts(test wire.AgentSuiteCase, r wire.AgentEvalCaseResult) bool {
	mismatch := r.ErrorCode == "tool_calls_mismatch" || r.ErrorCode == "tool_and_answer_mismatch"
	if r.ToolCallsExpected == nil {
		return !mismatch && r.ToolCallsObserved == 0 && r.ToolCallsMatched == 0 && r.ToolCallsPremature == nil &&
			(r.Status == "ERROR" || !test.ChecksTools())
	}
	expected := len(test.ToolCalls)
	staged := wire.HasToolStages(test.ToolCalls)
	if !test.ChecksTools() || *r.ToolCallsExpected != expected || r.ToolCallsObserved < 0 ||
		r.ToolCallsMatched < 0 || r.ToolCallsMatched > min(expected, r.ToolCallsObserved) ||
		!ValidPrematureCount(test, r.ToolCallsPremature, r.ToolCallsObserved-r.ToolCallsMatched) {
		return false
	}
	if r.Status == "ERROR" {
		// Legacy jobs could retain counters after an interrupted positive
		// fixture trial. A zero expectation never had this behavior.
		return expected > 0 && !staged && !mismatch
	}
	return mismatch == (r.ToolCallsObserved != expected || r.ToolCallsMatched != expected)
}

// Check the persisted verdicts against the immutable suite. Never grade
// the redacted, possibly truncated preview or infer an absent observation.
func ValidCreatorChecks(test wire.AgentSuiteCase, r wire.AgentEvalCaseResult) bool {
	if !validToolCounts(test, r) {
		return false
	}
	measured := test.StateCheck != nil && r.Status != "ERROR"
	if measured != (r.StateMatched != nil) || measured != (r.EffectsMatched != nil) {
		return false
	}
	missedOutcome := measured && (!*r.StateMatched || !*r.EffectsMatched)
	toolsOK := r.ToolCallsExpected != nil && r.ToolCallsMatched == *r.ToolCallsExpected && r.ToolCallsObserved == *r.ToolCallsExpected
	if missedOutcome && r.Status != "FAILED" || (r.ErrorCode == "business_outcome_mismatch") != (missedOutcome && toolsOK) {
		return false
	}
	if r.Status == "ERROR" {
		if r.JSONSchemaMatched != nil {
			return false
		}
		if len(r.CheckedTurns) == 0 {
			return len(r.FailedTurns) == 0
		}
		if r.ErrorCode != "invalid_output" && r.ErrorCode != "incomplete_trajectory" {
			return false
		}
	}
	if len(r.CheckedTurns) != len(test.TurnChecks) {
		return false
	}
	// The suite is sorted and unique. Consuming failures in the same
	// traversal rejects duplicates, out-of-order and unchecked turns.
	missed := 0
	for i, check := range test.TurnChecks {
		if r.CheckedTurns[i] != check.Turn {
			return false
		}
		if missed < len(r.FailedTurns) && r.FailedTurns[missed] == check.Turn {
			missed++
		}
	}
	if missed != len(r.FailedTurns) {
		return false
	}
	if r.Status == "ERROR" {
		return true
	}
	schema := r.JSONSchemaMatched
	if (test.Grader == "json_schema") != (schema != nil) {
		return false
	}
	switch r.Status {
	case "PASSED":
		return r.ErrorCode == "" && missed == 0 && (schema == nil || *schema)
	case "FAILED":
		// Legacy failures may lack a diagnostic. For a structured answer
		// that matched, another configured obligation must explain the miss.
		if schema != nil && *schema && missed == 0 && !test.ChecksTools() && test.MaxSteps == 0 {
			return false
		}
		switch r.ErrorCode {
		case "turn_checks_mismatch":
			return missed > 0 && (schema == nil || *schema)
		case "json_schema_mismatch":
			return schema != nil && !*schema
		case "invalid_json_output":
			return test.Grader == "json_equal" || schema != nil && !*schema
		case "answer_mismatch", "required_text_missing":
			return schema == nil
		case "tool_calls_mismatch", "tool_and_answer_mismatch":
			return test.ChecksTools() && (schema == nil || *schema == (r.ErrorCode == "tool_calls_mismatch"))
		case "step_limit_exceeded", "answer_and_step_limit":
			return test.MaxSteps > 0 && (schema == nil || *schema == (r.ErrorCode == "step_limit_exceeded"))
		case "event_decision_mismatch":
			// Only an expected publication may have a schema. Silence in
			// that case is a missed decision and has no matching answer.
			return test.EventPayload != "" && (schema == nil || !*schema)
		}
		return true
	default:
		return false
	}
}

func evalEventRate(n, total int) *float64 {
	if total == 0 {
		return nil
	}
	rate := float64(n) / float64(total)
	return &rate
}
