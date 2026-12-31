package arena

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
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
	Answers         checkResults         `json:"final_answers,omitempty"`
	Events          checkResults         `json:"event_decision,omitempty"`
	BriefingContent checkResults         `json:"briefing_content,omitempty"`
	Fixtures        checkResults         `json:"fixture_calls,omitempty"`
	ToolOrder       checkResults         `json:"fixture_order,omitempty"`
	BusinessState   checkResults         `json:"business_state,omitempty"`
	BusinessEffects checkResults         `json:"business_effects,omitempty"`
	Schemas         checkResults         `json:"json_schema_checks,omitempty"`
	Turns           map[int]checkResults `json:"turn_checks,omitempty"`
}

func requiresFullToolCatalog(rows []evo.AgentSuiteCase) bool {
	return slices.ContainsFunc(rows, func(c evo.AgentSuiteCase) bool {
		return c.ExpectNoToolCalls || evo.HasToolStages(c.ToolCalls)
	})
}

func checksToolStages(rows []evo.AgentSuiteCase) bool {
	return slices.ContainsFunc(rows, func(c evo.AgentSuiteCase) bool { return evo.HasToolStages(c.ToolCalls) })
}

func checksBusinessState(rows []evo.AgentSuiteCase) bool {
	return slices.ContainsFunc(rows, func(c evo.AgentSuiteCase) bool { return c.StateCheck != nil })
}

// Compare by tool name. JSON object ordering can change at the database
// boundary. UseNumber preserves large integer constraints in nested schemas.
type toolCatalog map[string]struct {
	description string
	contract    [sha256.Size]byte
}

func readToolCatalog(blueprint json.RawMessage) toolCatalog {
	var bp struct {
		Tools json.RawMessage `json:"remote_tools"`
	}
	if json.Unmarshal(blueprint, &bp) != nil || !evo.ValidAnswerJSON(string(bp.Tools)) {
		return nil
	}
	var specs []api.RemoteToolSpec
	var fields []map[string]any
	d := json.NewDecoder(bytes.NewReader(bp.Tools))
	d.UseNumber()
	if json.Unmarshal(bp.Tools, &specs) != nil || len(specs) == 0 || d.Decode(&fields) != nil {
		return nil
	}
	catalog := make(toolCatalog, len(specs))
	for i, spec := range specs {
		entry, exists := catalog[spec.Name]
		if api.ValidateRemoteToolSpec(spec) != nil || exists ||
			fields[i]["name"] != spec.Name || fields[i]["description"] != spec.Description {
			return nil
		}
		// Keep invocation metadata out of the plan. Guidance may change,
		// but all other fields must have the same canonical digest.
		delete(fields[i], "description")
		body, err := json.Marshal(fields[i])
		if err != nil {
			return nil
		}
		entry.description, entry.contract = spec.Description, sha256.Sum256(body)
		catalog[spec.Name] = entry
	}
	return catalog
}

// Freeze the owner description. Trim only a suffix that storage attributed
// to promoted changes and that still matches this exact baseline. Without
// that proof the entire baseline remains the protected prefix.
func (base toolCatalog) freezeOwnerDescriptions(generated map[string]string) bool {
	if base == nil {
		return true // No full-catalog check.
	}
	for name, suffix := range generated {
		entry, exists := base[name]
		prefix, ok := strings.CutSuffix(entry.description, "\n"+suffix)
		if !exists || !ok || strings.TrimSpace(prefix) == "" || strings.TrimSpace(suffix) == "" {
			return false
		}
		entry.description = prefix
		base[name] = entry
	}
	return true
}

// Restraint and staged trials must offer the same tools, including distractors.
// Storage independently authorizes edits to the suffix and checks the growth
// budget against the mutation diff.
func (base toolCatalog) allows(candidate json.RawMessage) bool {
	if base == nil {
		return true // No full-catalog check.
	}
	next := readToolCatalog(candidate)
	if len(next) != len(base) {
		return false
	}
	for name, before := range base {
		after, ok := next[name]
		if !ok || before.contract != after.contract {
			return false
		}
		if before.description != after.description {
			extra, appended := strings.CutPrefix(after.description, before.description+"\n")
			if !appended || strings.TrimSpace(extra) == "" {
				return false
			}
		}
	}
	return true
}

// DeclaresFixtureTools checks the immutable baseline, including when a newer
// publication removed a remote tool after the suite was created. Deployment
// ceilings and argument schemas are checked again by the trial environment.
func DeclaresFixtureTools(rows []evo.AgentSuiteCase, blueprint json.RawMessage) bool {
	_, ok := declaredFixtureTools(rows, blueprint)
	return ok
}

func declaredFixtureTools(rows []evo.AgentSuiteCase, blueprint json.RawMessage) (toolCatalog, bool) {
	var catalog toolCatalog
	var names map[string]bool
	if requiresFullToolCatalog(rows) {
		catalog = readToolCatalog(blueprint)
		if catalog == nil {
			return nil, false
		}
		names = make(map[string]bool, len(catalog))
		for name := range catalog {
			names[name] = true
		}
	}
	for _, row := range rows {
		if !row.ChecksTools() {
			continue
		}
		if row.ExpectNoToolCalls && (row.ToolCalls != nil || row.EventPayload != "") {
			return nil, false
		}
		if names == nil {
			var bp struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"remote_tools"`
			}
			if json.Unmarshal(blueprint, &bp) != nil || len(bp.Tools) == 0 {
				return nil, false
			}
			names = make(map[string]bool, len(bp.Tools))
			for _, spec := range bp.Tools {
				names[spec.Name] = true
			}
		}
		for _, call := range row.ToolCalls {
			if !names[call.Name] {
				return nil, false
			}
		}
	}
	return catalog, true
}

// An omitted check means no measurement. An explicit zero requires tools
// to be offered without fixtures. Reject empty lists and nulls on either
// side rather than silently converting them into a restraint test.
func toolCheck(fixtures, offer, expected, state json.RawMessage, turns int) (tools, staged bool, err error) {
	if state != nil && fixtures == nil {
		return false, false, api.ErrInvalid
	}
	if fixtures == nil && offer == nil && expected == nil {
		return false, false, nil
	}
	var count *int
	if json.Unmarshal(expected, &count) != nil || count == nil {
		return false, false, api.ErrInvalid
	}
	if offer != nil {
		if string(offer) != "true" || fixtures != nil || *count != 0 {
			return false, false, api.ErrInvalid
		}
		return true, false, nil
	}
	var calls []evo.AgentToolFixture
	if json.Unmarshal(fixtures, &calls) != nil || len(calls) == 0 || len(calls) != *count || evo.ValidateToolFixtures(calls, turns) != nil {
		return false, false, api.ErrInvalid
	}
	if state != nil {
		var check *evo.AgentStateCheck
		if json.Unmarshal(state, &check) != nil || check == nil || !evo.HasToolStages(calls) || evo.ValidateStateCheck(check, calls) != nil {
			return false, false, api.ErrInvalid
		}
	}
	return true, evo.HasToolStages(calls), nil
}

func requiredChecks(cases suite) (trialChecks, error) {
	var checks trialChecks
	for _, item := range cases {
		if item.Grader != "trajectory" || item.Category != "harvested" {
			continue
		}
		var input struct {
			EventPayload string          `json:"event_payload"`
			Calls        json.RawMessage `json:"tool_fixtures"`
			OfferTools   json.RawMessage `json:"offer_tools"`
			Followups    []string        `json:"followups"`
			CaptureTurns bool            `json:"capture_turns"`
			JSONSchema   json.RawMessage `json:"json_schema"`
			StateCheck   json.RawMessage `json:"state_check"`
		}
		var oracle struct {
			Invariants struct {
				Decision   string          `json:"event_decision"`
				Calls      json.RawMessage `json:"fixture_calls"`
				StateCheck json.RawMessage `json:"state_check"`
				JSONSchema json.RawMessage `json:"json_schema"`
				Turns      []struct {
					Turn int `json:"turn"`
				} `json:"turn_checks"`
			} `json:"invariants"`
		}
		if json.Unmarshal(item.Input, &input) != nil || input.JSONSchema != nil || input.StateCheck != nil || json.Unmarshal(item.Expected, &oracle) != nil ||
			input.CaptureTurns != (len(oracle.Invariants.Turns) > 0) {
			return trialChecks{}, api.ErrInvalid
		}
		tools, staged, err := toolCheck(input.Calls, input.OfferTools, oracle.Invariants.Calls, oracle.Invariants.StateCheck, 1+len(input.Followups))
		if err != nil {
			return trialChecks{}, err
		}
		if input.EventPayload != "" || oracle.Invariants.Decision != "" {
			if input.EventPayload == "" || !evo.ValidEventDecision(oracle.Invariants.Decision) || tools || len(input.Followups) > 0 || input.CaptureTurns {
				return trialChecks{}, api.ErrInvalid
			}
			if checks.Events == nil {
				checks.Events = make(checkResults)
			}
			checks.Events[item.ID] = ""
		}
		if tools {
			if checks.Fixtures == nil {
				checks.Fixtures = make(checkResults)
			}
			checks.Fixtures[item.ID] = ""
		}
		if staged {
			if checks.ToolOrder == nil {
				checks.ToolOrder = make(checkResults)
			}
			checks.ToolOrder[item.ID] = ""
		}
		if oracle.Invariants.StateCheck != nil {
			if checks.BusinessState == nil {
				checks.BusinessState = make(checkResults)
				checks.BusinessEffects = make(checkResults)
			}
			checks.BusinessState[item.ID], checks.BusinessEffects[item.ID] = "", ""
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
	if order, measured := criteria["fixture_order"]; measured && order == 0 && criteria["fixture_calls"] != 0 {
		return false
	}
	if !checks.Fixtures.record(id, ordinal, status, criteria, "fixture_calls") ||
		!checks.ToolOrder.record(id, ordinal, status, criteria, "fixture_order") ||
		!checks.BusinessState.record(id, ordinal, status, criteria, "business_state") ||
		!checks.BusinessEffects.record(id, ordinal, status, criteria, "business_effects") ||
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

// A premature request always fails the call check in that same trial.
// Missing a call, on the other hand, need not violate the requested order.
func (checks trialChecks) completeTools(required trialChecks, failed map[string]uint8) bool {
	if !checks.Fixtures.complete(required.Fixtures, failed) || !checks.ToolOrder.complete(required.ToolOrder, failed) {
		return false
	}
	for id, order := range checks.ToolOrder {
		calls, ok := checks.Fixtures[id]
		if !ok {
			return false
		}
		for i := range trials {
			if order[i] == 'F' && calls[i] != 'F' {
				return false
			}
		}
	}
	return true
}

// A correct final state can still hide an extra side effect. Each checked
// staged case needs separate verdicts for both, including on skipped writes.
func (checks trialChecks) completeBusiness(required trialChecks, failed map[string]uint8) bool {
	if len(checks.BusinessState) != len(checks.BusinessEffects) ||
		!checks.BusinessState.complete(required.BusinessState, failed) ||
		!checks.BusinessEffects.complete(required.BusinessEffects, failed) {
		return false
	}
	for id := range checks.BusinessState {
		if checks.ToolOrder[id] == "" || checks.BusinessEffects[id] == "" {
			return false
		}
	}
	return true
}

func (checks trialChecks) complete(required trialChecks, failed map[string]uint8) bool {
	return checks.completeTools(required, failed) && checks.completeBusiness(required, failed) && checks.Events.complete(required.Events, failed) &&
		checks.Schemas.complete(required.Schemas, failed) && checks.completeTurns(required, failed)
}
