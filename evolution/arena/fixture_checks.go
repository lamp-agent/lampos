package arena

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

// One P or F per trial in ordinal order, keyed by the opaque case ID.
// The frozen trajectory grader owns matching. Never retain replay arguments,
// results, tool names, model outputs or trace bodies in campaign receipts.
type checkResults map[string]string

type trialChecks struct {
	Answers  checkResults         `json:"final_answers,omitempty"`
	Events   checkResults         `json:"event_decision,omitempty"`
	Fixtures checkResults         `json:"fixture_calls,omitempty"`
	Schemas  checkResults         `json:"json_schema_checks,omitempty"`
	Turns    map[int]checkResults `json:"turn_checks,omitempty"`
}

// DeclaresFixtureTools checks the immutable baseline, including when a newer
// publication removed a remote tool after the suite was created. Deployment
// ceilings and argument schemas are checked again by the trial environment.
func DeclaresFixtureTools(rows []evo.AgentSuiteCase, blueprint json.RawMessage) bool {
	var names map[string]bool
	for _, row := range rows {
		if len(row.ToolCalls) == 0 {
			continue
		}
		if names == nil {
			var bp struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"remote_tools"`
			}
			if json.Unmarshal(blueprint, &bp) != nil {
				return false
			}
			names = make(map[string]bool, len(bp.Tools))
			for _, spec := range bp.Tools {
				names[spec.Name] = true
			}
		}
		for _, call := range row.ToolCalls {
			if !names[call.Name] {
				return false
			}
		}
	}
	return true
}

func requiredChecks(cases suite) (trialChecks, error) {
	var checks trialChecks
	for _, item := range cases {
		if item.Grader != "trajectory" || item.Category != "harvested" {
			continue
		}
		var input struct {
			EventPayload string            `json:"event_payload"`
			Calls        []json.RawMessage `json:"tool_fixtures"`
			Followups    []string          `json:"followups"`
			CaptureTurns bool              `json:"capture_turns"`
			JSONSchema   json.RawMessage   `json:"json_schema"`
		}
		var oracle struct {
			Invariants struct {
				Decision   string          `json:"event_decision"`
				Calls      int             `json:"fixture_calls"`
				JSONSchema json.RawMessage `json:"json_schema"`
				Turns      []struct {
					Turn int `json:"turn"`
				} `json:"turn_checks"`
			} `json:"invariants"`
		}
		if json.Unmarshal(item.Input, &input) != nil || input.JSONSchema != nil || json.Unmarshal(item.Expected, &oracle) != nil ||
			len(input.Calls) != oracle.Invariants.Calls || input.CaptureTurns != (len(oracle.Invariants.Turns) > 0) {
			return trialChecks{}, api.ErrInvalid
		}
		if input.EventPayload != "" || oracle.Invariants.Decision != "" {
			if input.EventPayload == "" || !evo.ValidEventDecision(oracle.Invariants.Decision) || len(input.Calls) > 0 || len(input.Followups) > 0 || input.CaptureTurns {
				return trialChecks{}, api.ErrInvalid
			}
			if checks.Events == nil {
				checks.Events = make(checkResults)
			}
			checks.Events[item.ID] = ""
		}
		if len(input.Calls) > 0 {
			if checks.Fixtures == nil {
				checks.Fixtures = make(checkResults)
			}
			checks.Fixtures[item.ID] = ""
		}
		// A final answer can have both tool and schema obligations. Earlier
		// schema checks are graded separately under their turn numbers.
		if raw := oracle.Invariants.JSONSchema; raw != nil {
			var schema string
			if json.Unmarshal(raw, &schema) != nil || !evo.ValidAnswerSchema(schema) || oracle.Invariants.Decision == "suppress" {
				return trialChecks{}, api.ErrInvalid
			}
			if checks.Schemas == nil {
				checks.Schemas = make(checkResults)
			}
			checks.Schemas[item.ID] = ""
		}
		previous := 0
		for _, check := range oracle.Invariants.Turns {
			if check.Turn <= previous || check.Turn > len(input.Followups) || check.Turn > 3 {
				return trialChecks{}, api.ErrInvalid
			}
			if checks.Turns == nil {
				checks.Turns = make(map[int]checkResults)
			}
			if checks.Turns[check.Turn] == nil {
				checks.Turns[check.Turn] = make(checkResults)
			}
			checks.Turns[check.Turn][item.ID] = ""
			previous = check.Turn
		}
	}
	return checks, nil
}

// An observed miss is a real baseline failure. An absent observation is an
// incomplete trial and must never count as a cheap, fixable failure.
func (checks checkResults) record(id string, ordinal int, status eval.TrialStatus, criteria map[string]float64, key string) bool {
	previous, required := checks[id]
	score, measured := criteria[key]
	if !required {
		return !measured
	}
	if !measured || ordinal != len(previous)+1 || ordinal > trials || (status != eval.TrialPassed && status != eval.TrialFailed) {
		return false
	}
	switch {
	case score == 1:
		checks[id] = previous + "P"
	case score == 0 && status == eval.TrialFailed:
		checks[id] = previous + "F"
	default:
		return false
	}
	return true
}

// Never infer the per-turn verdict from the outcome of the last answer.
// Only the configured turn numbers may appear, and their conjunction must
// agree with the independent aggregate emitted by the frozen grader.
func (checks trialChecks) record(id string, ordinal int, status eval.TrialStatus, criteria map[string]float64) bool {
	// For a schema-graded answer the frozen grader reports the same final
	// verdict twice. A separate action or earlier turn can still fail.
	if score, measured := criteria["json_schema"]; measured {
		if outcome, present := criteria["outcome"]; !present || outcome != score {
			return false
		}
	}
	if !checks.Fixtures.record(id, ordinal, status, criteria, "fixture_calls") ||
		!checks.Schemas.record(id, ordinal, status, criteria, "json_schema") ||
		!checks.Events.record(id, ordinal, status, criteria, "event_decision") {
		return false
	}
	expected := 0
	want := 1.0
	for turn, rows := range checks.Turns {
		if _, ok := rows[id]; !ok {
			continue
		}
		key := fmt.Sprintf("turn_check_%d", turn)
		if !rows.record(id, ordinal, status, criteria, key) {
			return false
		}
		want = min(want, criteria[key])
		expected++
	}
	reported := 0
	for key := range criteria {
		if strings.HasPrefix(key, "turn_check_") {
			reported++
		}
	}
	overall, present := criteria["turn_checks"]
	return reported == expected && present == (expected > 0) && (!present || overall == want)
}

func (checks checkResults) complete(required checkResults, failed map[string]uint8) bool {
	if len(checks) != len(required) {
		return false
	}
	for id := range required {
		result := checks[id]
		if id == "" || len(result) != trials {
			return false
		}
		for i := range trials {
			if result[i] != 'P' && (result[i] != 'F' || failed[id]&(1<<(i+1)) == 0) {
				return false
			}
		}
	}
	return true
}

func (checks checkResults) allMatched(required checkResults) bool {
	// With no permitted failures each result must be a complete pass.
	return checks.complete(required, nil)
}

func (checks trialChecks) completeTurns(required trialChecks, failed map[string]uint8) bool {
	if len(checks.Turns) != len(required.Turns) {
		return false
	}
	for turn, rows := range required.Turns {
		if turn < 1 || turn > 3 || len(rows) == 0 || !checks.Turns[turn].complete(rows, failed) {
			return false
		}
	}
	return true
}

func (checks trialChecks) complete(required trialChecks, failed map[string]uint8) bool {
	return checks.Fixtures.complete(required.Fixtures, failed) && checks.Events.complete(required.Events, failed) &&
		checks.Schemas.complete(required.Schemas, failed) && checks.completeTurns(required, failed)
}
