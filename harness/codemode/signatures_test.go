package codemode

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestTypeScriptToolDeclarations(t *testing.T) {
	tool := fixture(func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return nil, nil
	})
	tool.Description = "Search\n}; declare const unsafe: any;"
	tool.Parameters = json.RawMessage(`{
		"type":"object","additionalProperties":false,"required":["nested","size"],
		"properties":{
			"size":{"enum":[9007199254740993,"all",null]},
			"nested":{"type":"array","items":{"type":"object","additionalProperties":false,
				"properties":{"with-dash":{"type":["boolean","null"]}}}},
			"odd\"\nname":{"$ref":"#/$defs/value"}
		}
	}`)
	empty := tool
	empty.Description = ""
	empty.Parameters = json.RawMessage(`{"type":"object","additionalProperties":false}`)
	got, err := Signatures(map[string]Tool{"plain": empty, "notes.lookup": tool})
	if err != nil {
		t.Fatal(err)
	}
	const want = `type JSONValue = null | boolean | number | string | JSONValue[] | { [key: string]: JSONValue };
declare const tools: {
  // "Search\n}; declare const unsafe: any;"
  "notes.lookup"(args: { nested: Array<{ "with-dash"?: boolean | null; }>; "odd\"\nname"?: unknown; size: 9007199254740993 | "all" | null; }): JSONValue;
  plain(args: Record<string, never>): JSONValue;
};
`
	if got != want {
		t.Fatalf("generated declaration\n%s\nwant\n%s", got, want)
	}
}

func TestSignatureTypeFallbacks(t *testing.T) {
	tool := fixture(func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return nil, nil
	})
	for _, tc := range []struct {
		schema string
		want   string
	}{
		{`{"$ref":"#/$defs/options"}`, "unknown"},
		{`false`, "never"},
		{`{"type":"object","additionalProperties":{"type":"array","items":{"type":"number"}}}`, "Record<string, Array<number>>"},
		{`{"type":"object","properties":{"optional":{"const":"fixed"}},"required":["other"]}`, `{ optional?: "fixed"; other: unknown; [key: string]: unknown; }`},
	} {
		tool.Parameters = json.RawMessage(tc.schema)
		got, err := Signatures(map[string]Tool{"example": tool})
		if err != nil || !strings.Contains(got, "example(args: " + tc.want + "): JSONValue;") {
			t.Errorf("schema %s produced %q, error %v", tc.schema, got, err)
		}
	}
}
