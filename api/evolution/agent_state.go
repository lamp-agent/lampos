package evolution

import (
	"encoding/json"
	"maps"
	"slices"

	"github.com/lamp-agent/lampos/api"
)

// AgentStateCheck is a private, bounded description of a synthetic ledger.
// Nothing here grants permission to invoke a business service.
type AgentStateCheck struct {
	Initial         map[string]string      `json:"initial"`
	Expected        map[string]string      `json:"expected"`
	ExpectedEffects map[string]int         `json:"expected_effects"`
	Transitions     []AgentStateTransition `json:"transitions"`
}

// Fixture is the one-based index of a matched call in the pinned case.
type AgentStateTransition struct {
	Fixture int               `json:"fixture"`
	When    map[string]string `json:"when,omitempty"`
	Set     map[string]string `json:"set,omitempty"`
	Effects []string          `json:"effects,omitempty"`
}

func (s *AgentStateCheck) UnmarshalJSON(data []byte) error {
	// State keys are user-defined. Only the two structural levels have
	// reserved names. Preserve key case and reject duplicate or null fields.
	if !scanDocument(string(data), func(key string, depth int) bool {
		switch depth {
		case 1:
			return key == "initial" || key == "expected" || key == "expected_effects" || key == "transitions"
		case 3:
			return key == "fixture" || key == "when" || key == "set" || key == "effects"
		}
		return true
	}) {
		return api.ErrInvalid
	}
	type plain AgentStateCheck
	var in struct {
		plain
		Transitions []struct {
			Fixture int                           `json:"fixture"`
			When    suiteField[map[string]string] `json:"when"`
			Set     suiteField[map[string]string] `json:"set"`
			Effects suiteField[[]string]          `json:"effects"`
		} `json:"transitions"`
	}
	if json.Unmarshal(data, &in) != nil || len(in.Transitions) == 0 || len(in.Transitions) > maxToolFixtures {
		return api.ErrInvalid
	}
	next := AgentStateCheck(in.plain)
	for _, t := range in.Transitions {
		next.Transitions = append(next.Transitions, AgentStateTransition{
			Fixture: t.Fixture, When: t.When.value, Set: t.Set.value, Effects: t.Effects.value,
		})
	}
	*s = next
	return nil
}

func (s *AgentStateCheck) clone() *AgentStateCheck {
	if s == nil {
		return nil
	}
	next := &AgentStateCheck{Initial: maps.Clone(s.Initial), Expected: maps.Clone(s.Expected),
		ExpectedEffects: maps.Clone(s.ExpectedEffects), Transitions: slices.Clone(s.Transitions)}
	for i, t := range next.Transitions {
		next.Transitions[i].When = maps.Clone(t.When)
		next.Transitions[i].Set = maps.Clone(t.Set)
		next.Transitions[i].Effects = slices.Clone(t.Effects)
	}
	return next
}

// ValidateStateCheck requires indexed execution receipts. A stage of one
// suffices for otherwise unordered tools. State comparisons cover every key.
func ValidateStateCheck(s *AgentStateCheck, calls []AgentToolFixture) error {
	if s == nil {
		return nil
	}
	if !HasToolStages(calls) || len(calls) > maxToolFixtures || len(s.Initial) == 0 || len(s.Initial) > 32 ||
		len(s.Expected) != len(s.Initial) || s.ExpectedEffects == nil || len(s.ExpectedEffects) > 32 ||
		len(s.Transitions) == 0 || len(s.Transitions) > len(calls) {
		return api.ErrInvalid
	}
	valid := func(values map[string]string) bool {
		for k, v := range values {
			if _, ok := s.Initial[k]; !ok || !agentCaseID.MatchString(k) || !validSuiteText(v, 256) {
				return false
			}
		}
		return values == nil || len(values) > 0
	}
	if !valid(s.Initial) || !valid(s.Expected) {
		return api.ErrInvalid
	}
	for name, n := range s.ExpectedEffects {
		if !agentCaseID.MatchString(name) || n < 1 || n > 64 {
			return api.ErrInvalid
		}
	}
	var seen [maxToolFixtures + 1]bool
	for _, t := range s.Transitions {
		if t.Fixture < 1 || t.Fixture > len(calls) || seen[t.Fixture] ||
			!valid(t.When) || !valid(t.Set) || t.Set == nil && t.Effects == nil ||
			t.Effects != nil && (len(t.Effects) < 1 || len(t.Effects) > 8) {
			return api.ErrInvalid
		}
		seen[t.Fixture] = true
		for _, name := range t.Effects {
			if !agentCaseID.MatchString(name) {
				return api.ErrInvalid
			}
		}
	}
	return nil
}
