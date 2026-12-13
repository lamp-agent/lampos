package graders

import (
	"bytes"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

// A staged receipt identifies a match without exposing arguments or results.
// Check its dependencies independently of the replay driver's counters.
type fixtureStages struct {
	calls   []wire.AgentToolFixture
	matched []bool
	turns   int
	step    int
	turn    int
	stage   int
	pending map[string]string
	blocked int
}

func readFixtureStages(input json.RawMessage, expected *int) (*fixtureStages, error) {
	// Legacy positive fixture oracles can contain only a count and a trace.
	if expected == nil || *expected == 0 {
		return nil, nil
	}
	if raw := bytes.TrimSpace(input); len(raw) == 0 || raw[0] != '{' {
		return nil, nil
	}
	in := fixtureFields(input, "tool_fixtures", "followups", "offer_tools", "event_payload")
	if in == nil {
		return nil, api.ErrInvalid
	}
	if in["tool_fixtures"] == nil {
		return nil, nil
	}
	var calls []wire.AgentToolFixture
	if json.Unmarshal(in["tool_fixtures"], &calls) != nil || len(calls) != *expected {
		return nil, api.ErrInvalid
	}
	if !wire.HasToolStages(calls) {
		return nil, nil
	}
	var followups []string
	if raw := in["followups"]; raw != nil && (json.Unmarshal(raw, &followups) != nil || followups == nil) {
		return nil, api.ErrInvalid
	}
	for _, prompt := range followups {
		if !nonemptyTurn(prompt) {
			return nil, api.ErrInvalid
		}
	}
	turns := 1 + len(followups)
	if in["offer_tools"] != nil || in["event_payload"] != nil || wire.ValidateToolFixtures(calls, turns) != nil {
		return nil, api.ErrInvalid
	}
	return &fixtureStages{calls: calls, turns: turns, matched: make([]bool, len(calls))}, nil
}

func (s *fixtureStages) distinctTools() int {
	names := make(map[string]bool)
	for _, call := range s.calls {
		names[call.Name] = true
	}
	return len(names)
}

func (s *fixtureStages) observeStep(raw json.RawMessage, m eval.ModelStepObservation) bool {
	fields := fixtureFields(raw, "step", "tool_calls", "completed", "role", "fixture_turn")
	if m.Step != s.step+1 || string(fields["completed"]) != "true" || m.ToolCalls == nil {
		return false
	}
	var role providers.Role
	if name := fields["role"]; name != nil && (json.Unmarshal(name, &role) != nil || role == "") {
		return false
	}
	s.step = m.Step
	s.pending = nil
	if role == providers.Compactor {
		return fields["fixture_turn"] == nil && len(m.ToolCalls) == 0
	}
	if m.FixtureTurn < 1 || m.FixtureTurn > s.turns || m.FixtureTurn < s.turn || m.FixtureTurn > s.turn+1 {
		return false
	}
	s.turn = m.FixtureTurn
	// Validation orders each turn's fixtures by stage. Freeze the first
	// unfinished stage when this model step opens. A receipt later in the
	// same batch can never unlock a stage for another parallel proposal.
	s.stage = -1
	for i, call := range s.calls {
		if call.Turn == s.turn && !s.matched[i] {
			s.stage = call.Stage
			break
		}
	}
	// A proposal can be rejected before dispatch. Such proposals still
	// count in the summary but do not grant access to a later stage.
	if len(m.ToolCalls) > 0 {
		// Struct decoding alone permits "ID" alongside "id".
		var proposed []map[string]string
		if json.Unmarshal(fields["tool_calls"], &proposed) != nil {
			return false
		}
		s.pending = make(map[string]string, len(m.ToolCalls))
		for _, call := range proposed {
			if len(call) != 2 || call["id"] == "" || call["name"] == "" {
				return false
			}
			s.pending[call["id"]] = call["name"]
		}
	}
	return true
}

func (s *fixtureStages) observeTool(e eval.Observation, t eval.ToolObservation) bool {
	fields := fixtureFields(e.Data, "step", "name", "call_id", "fixture_index")
	if fields == nil || s.step != t.Step || s.pending[t.CallID] != t.Name {
		return false
	}
	delete(s.pending, t.CallID)
	if e.Type == eval.ToolDeferredEvent {
		return fields["fixture_index"] == nil
	}
	if t.FixtureIndex < 1 || t.FixtureIndex > len(s.calls) {
		return false
	}
	index := t.FixtureIndex - 1
	current := s.calls[index]
	if current.Turn != s.turn || current.Name != t.Name || s.matched[index] {
		return false
	}
	if e.Type == eval.ToolStageBlockedEvent {
		if s.stage < 1 || current.Stage <= s.stage {
			return false
		}
		// The same signature may occur in multiple stages. The driver must
		// consume an available match before it can report an early repeat.
		for i, ready := range s.calls[:index] {
			if !s.matched[i] && ready.Stage == s.stage && ready.Matches(s.turn, current.Name, current.Arguments) {
				return false
			}
		}
		s.blocked++ // A blocked proposal does not consume the fixture.
		return true
	}
	if current.Stage != s.stage {
		return false
	}
	s.matched[index] = true
	return true
}
