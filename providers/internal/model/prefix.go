package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

// CanonicalTools produces the wire-order schemas used for inference and cassette matching.
// Decode raw schemas because json.Marshal only sorts map keys, not RawMessage bytes.
func CanonicalTools(tools []ToolDefinition) ([]ToolDefinition, error) {
	defs := slices.Clone(tools)
	slices.SortFunc(defs, func(a, b ToolDefinition) int { return strings.Compare(a.Name, b.Name) })
	for i := range defs {
		t := &defs[i]
		if t.Name == "" || (i > 0 && t.Name == defs[i-1].Name) || !json.Valid(t.Parameters) {
			return nil, errors.New("invalid or duplicate tool definition")
		}
		decoder := json.NewDecoder(bytes.NewReader(t.Parameters))
		decoder.UseNumber()
		var schema any
		if err := decoder.Decode(&schema); err != nil {
			return nil, err
		}
		params, err := json.Marshal(schema)
		if err != nil {
			return nil, err
		}
		t.Parameters = params
	}
	return defs, nil
}
