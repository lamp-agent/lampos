package evolution

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

// A null or repeated field must never silently remove a required trajectory
// check. Decode strictly at publication. The Arena also uses AgentSuiteCase
// as a partial projection of trial inputs for conversation keys.
func (in *AgentSuiteInput) UnmarshalJSON(data []byte) error {
	// DisallowUnknownFields still treats case variants as the same field.
	// The suite envelope and its case fields use lower-case ASCII. Nested
	// records have strict decoders, including case-sensitive state maps.
	if !scanDocument(string(data), func(key string, depth int) bool {
		if depth > 3 {
			return true
		}
		for _, c := range key {
			if c != '_' && (c < 'a' || c > 'z') {
				return false
			}
		}
		return true
	}) {
		return api.ErrInvalid
	}
	type fields AgentSuiteInput
	var wire struct {
		fields
		Cases []struct {
			AgentSuiteCase
			EventPayload      suiteField[string]           `json:"event_payload"`
			ExpectSuppressed  suiteField[bool]             `json:"expect_suppressed"`
			Answer            suiteField[string]           `json:"answer"`
			Grader            suiteField[string]           `json:"grader"`
			Followups         suiteField[[]string]         `json:"followups"`
			ToolCalls         fixtureList                  `json:"tool_calls"`
			StateCheck        suiteField[*AgentStateCheck] `json:"state_check"`
			ExpectNoToolCalls suiteField[bool]             `json:"expect_no_tool_calls"`
			TurnChecks        turnCheckList                `json:"turn_checks"`
		} `json:"cases"`
	}
	wire.ExpectedVersion = -1 // absent or null is not an explicit first version
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return api.ErrInvalid
	}
	*in = AgentSuiteInput(wire.fields)
	for _, row := range wire.Cases {
		if row.EventPayload.set && (row.EventPayload.value == "" || row.Followups.set) || row.ExpectSuppressed.value && !row.Answer.set ||
			row.ExpectNoToolCalls.set && (!row.ExpectNoToolCalls.value || row.ToolCalls != nil || row.EventPayload.set) {
			return api.ErrInvalid
		}
		row.AgentSuiteCase.EventPayload = row.EventPayload.value
		row.AgentSuiteCase.ExpectSuppressed = row.ExpectSuppressed.value
		row.AgentSuiteCase.Answer = row.Answer.value
		row.AgentSuiteCase.Grader = row.Grader.value
		row.AgentSuiteCase.Followups = row.Followups.value
		row.AgentSuiteCase.ToolCalls = row.ToolCalls
		row.AgentSuiteCase.StateCheck = row.StateCheck.value
		row.AgentSuiteCase.ExpectNoToolCalls = row.ExpectNoToolCalls.value
		row.AgentSuiteCase.TurnChecks = row.TurnChecks
		in.Cases = append(in.Cases, row.AgentSuiteCase)
	}
	return nil
}

// A duplicate, null or absent value must not downgrade an event assertion
// into a text case or manufacture an empty suppression answer.
type suiteField[T any] struct {
	set   bool
	value T
}

func (f *suiteField[T]) UnmarshalJSON(data []byte) error {
	if f.set || bytes.Equal(data, []byte("null")) || json.Unmarshal(data, &f.value) != nil {
		return api.ErrInvalid
	}
	f.set = true
	return nil
}

type fixtureList []AgentToolFixture
type turnCheckList []AgentTurnCheck

func (list *fixtureList) UnmarshalJSON(data []byte) error {
	return decodeSuiteList(data, (*[]AgentToolFixture)(list), maxToolFixtures)
}

func (list *turnCheckList) UnmarshalJSON(data []byte) error {
	return decodeSuiteList(data, (*[]AgentTurnCheck)(list), 3)
}

func decodeSuiteList[T any](data []byte, list *[]T, maxItems int) error {
	if *list != nil || json.Unmarshal(data, list) != nil || len(*list) < 1 || len(*list) > maxItems {
		return api.ErrInvalid
	}
	return nil
}

func (f *AgentToolFixture) UnmarshalJSON(data []byte) error {
	var next AgentToolFixture
	if err := decodeTurnFields(data, &next.Turn, &next.Stage, map[string]*string{
		"name": &next.Name, "arguments": &next.Arguments, "result": &next.Result,
	}, ""); err != nil {
		return err
	}
	*f = next
	return nil
}

func (c *AgentTurnCheck) UnmarshalJSON(data []byte) error {
	var next AgentTurnCheck
	if err := decodeTurnFields(data, &next.Turn, nil, map[string]*string{
		"answer": &next.Answer, "grader": &next.Grader,
	}, "grader"); err != nil {
		return err
	}
	*c = next
	return nil
}

// The ordinary encoding/json struct decoder permits duplicate keys, nulls
// and case-insensitive aliases. Only tool fixtures accept a stage. An
// explicit zero must not silently convert a staged turn to an unordered one.
func decodeTurnFields(data []byte, turn, stage *int, fields map[string]*string, optional string) error {
	if !utf8.Valid(data) || !json.Valid(data) || !validSurrogates(string(data)) {
		return api.ErrInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return api.ErrInvalid
	}
	seenTurn := false
	for decoder.More() {
		key, err := decoder.Token()
		name, ok := key.(string)
		if err != nil || !ok {
			return api.ErrInvalid
		}
		token, err := decoder.Token()
		if err != nil {
			return api.ErrInvalid
		}
		if name == "turn" && !seenTurn || name == "stage" && stage != nil {
			number, ok := token.(json.Number)
			if !ok {
				return api.ErrInvalid
			}
			n, err := number.Int64()
			if err != nil || int64(int(n)) != n {
				return api.ErrInvalid
			}
			if name == "stage" {
				if n < 1 || n > maxToolFixtures {
					return api.ErrInvalid
				}
				*stage = int(n)
				stage = nil // Reject a repeated stage.
			} else {
				*turn, seenTurn = int(n), true
			}
			continue
		}
		value, ok := token.(string)
		if !ok || fields[name] == nil {
			return api.ErrInvalid
		}
		*fields[name] = value
		delete(fields, name)
	}
	delete(fields, optional)
	if !seenTurn || len(fields) != 0 {
		return api.ErrInvalid
	}
	return nil
}
