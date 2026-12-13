package graders

import (
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

// Absence skips the check. An explicit zero asks for restraint, so neither
// null nor a repeated field can safely decode into the integer zero value.
type fixtureExpectation struct{ count *int }

func (v *fixtureExpectation) UnmarshalJSON(raw []byte) error {
	if v.count != nil || json.Unmarshal(raw, &v.count) != nil || v.count == nil || *v.count < 0 || *v.count > 8 {
		return api.ErrInvalid
	}
	return nil
}

// Counters can all be zero. Read exact field names and distinguish missing,
// repeated and null fields before interpreting the totals. Only the original
// positive fixture trials can omit the catalog size.
func readFixtureSummary(raw json.RawMessage) (eval.ToolFixtureObservation, error) {
	var s eval.ToolFixtureObservation
	var counts map[string]*int
	if !wire.ValidAnswerJSON(string(raw)) || json.Unmarshal(raw, &counts) != nil ||
		counts["expected"] == nil || counts["observed"] == nil || counts["matched"] == nil {
		return s, api.ErrInvalid
	}
	if n, ok := counts["offered"]; ok {
		if n == nil || *n < 0 {
			return s, api.ErrInvalid
		}
		s.Offered = *n
		delete(counts, "offered")
	}
	if n, ok := counts["premature"]; ok {
		if n == nil || *n < 0 {
			return s, api.ErrInvalid
		}
		s.Premature = n
		delete(counts, "premature")
	}
	s.Expected, s.Observed, s.Matched = *counts["expected"], *counts["observed"], *counts["matched"]
	if len(counts) != 3 || min(s.Expected, s.Observed, s.Matched) < 0 {
		return s, api.ErrInvalid
	}
	return s, nil
}

// Check exact names for the fields governing this measurement. Native
// requests and model observations carry additional independent metadata.
func fixtureFields(raw json.RawMessage, names ...string) map[string]json.RawMessage {
	var fields map[string]json.RawMessage
	if !wire.ValidAnswerJSON(string(raw)) || json.Unmarshal(raw, &fields) != nil {
		return nil
	}
	for name := range fields {
		for _, key := range names {
			if name != key && strings.EqualFold(name, key) {
				return nil
			}
		}
	}
	return fields
}

// The native recorder emits a completed flag and an explicit list of model
// proposals. Typed ModelStepObservation records omit the flag and encode an
// empty nil slice as null. Neither kind of record may omit the proposal field.
func (f *traceFacts) recordRestraintStep(raw json.RawMessage) bool {
	fields := fixtureFields(raw, "step", "tool_calls", "completed", "role")
	if fields["step"] == nil || fields["tool_calls"] == nil {
		return false
	}
	if completed, ok := fields["completed"]; ok && (string(completed) != "true" || string(fields["tool_calls"]) == "null") {
		return false
	}
	// Compaction contributes to total steps but does not answer a user turn.
	var role providers.Role
	if name, ok := fields["role"]; ok && (json.Unmarshal(name, &role) != nil || role == "") {
		return false
	}
	if role != providers.Compactor {
		f.agentSteps++
	}
	return true
}

// Count even rejected proposals. A matching deferral can explain why a
// proposal did not execute, but an unbound receipt cannot prove restraint.
func (f traceFacts) completeRestraint(input json.RawMessage) bool {
	in := fixtureFields(input, "offer_tools", "tool_fixtures", "event_payload", "followups")
	if string(in["offer_tools"]) != "true" || in["tool_fixtures"] != nil || in["event_payload"] != nil || len(f.effects) != 0 {
		return false
	}
	var followups []string
	if raw := in["followups"]; raw != nil && (json.Unmarshal(raw, &followups) != nil || followups == nil) {
		return false
	}
	if f.agentSteps < len(followups)+1 {
		return false
	}
	for step := 1; step <= len(f.steps); step++ {
		if _, ok := f.steps[step]; !ok {
			return false
		}
	}
	for step, deferred := range f.deferrals {
		calls := make(map[string]string)
		for _, proposal := range f.steps[step].ToolCalls {
			calls[proposal.ID] = proposal.Name
		}
		for _, receipt := range deferred {
			if calls[receipt.CallID] != receipt.Name {
				return false
			}
			delete(calls, receipt.CallID)
		}
	}
	return true
}
