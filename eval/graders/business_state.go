package graders

import (
	"maps"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

// businessOutcome runs after indexed receipts have been checked against
// proposals, stage dependencies, and the driver's terminal summary. Neither
// assistant text nor tool response strings can assert a state change.
func (f traceFacts) businessOutcome(check *wire.AgentStateCheck) (bool, bool) {
	state := maps.Clone(check.Initial)
	effects := make(map[string]int)
	byFixture := make(map[int]wire.AgentStateTransition, len(check.Transitions))
	for _, t := range check.Transitions {
		byFixture[t.Fixture] = t
	}
	valid := true
	for step := 1; step <= len(f.steps); step++ {
		calls := f.tools[step]
		if len(calls) == 0 {
			continue
		}
		// Parallel proposals see the same pre-step state. No ordering of
		// receipt delivery may satisfy a dependency within this batch.
		writers := make(map[string]int)
		for _, call := range calls {
			for key := range byFixture[call.FixtureIndex].Set {
				writers[key]++
			}
		}
		next := maps.Clone(state)
		for _, call := range calls {
			t, ok := byFixture[call.FixtureIndex]
			if !ok {
				continue // read-only fixture
			}
			apply := true
			for key, want := range t.When {
				if state[key] != want {
					apply = false
				}
			}
			for key := range t.Set {
				if writers[key] != 1 {
					apply = false
				}
			}
			if !apply {
				valid = false
				continue
			}
			maps.Copy(next, t.Set)
			for _, name := range t.Effects {
				effects[name]++
			}
		}
		state = next
	}
	return valid && maps.Equal(state, check.Expected), maps.Equal(effects, check.ExpectedEffects)
}
