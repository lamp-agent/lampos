package codemode

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
)

var tsIdentifier = regexp.MustCompile(`^[A-Za-z_$][A-Za-z0-9_$]*$`)

// Signatures describes the Run allowlist as ambient TypeScript declarations.
// JSON Schema remains authoritative when the harness validates a tool call.
func Signatures(allowed map[string]Tool) (string, error) {
	names, err := toolNames(allowed)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	out.WriteString("type JSONValue = null | boolean | number | string | JSONValue[] | { [key: string]: JSONValue };\n")
	out.WriteString("declare const tools: {\n")
	for _, name := range names {
		tool := allowed[name]
		decoder := json.NewDecoder(bytes.NewReader(tool.Parameters))
		decoder.UseNumber()
		var schema any
		if err := decoder.Decode(&schema); err != nil {
			return "", fmt.Errorf("%w: invalid schema for %s", ErrTool, name)
		}
		if tool.Description != "" {
			// A single JSON-quoted line also escapes newlines and JS line separators.
			desc, _ := json.Marshal(tool.Description)
			fmt.Fprintf(&out, "  // %s\n", desc)
		}
		fmt.Fprintf(&out, "  %s(args: %s): JSONValue;\n", propertyName(name), schemaType(schema, 0))
	}
	out.WriteString("};\n")
	return out.String(), nil
}

func propertyName(name string) string {
	if tsIdentifier.MatchString(name) {
		return name
	}
	quoted, _ := json.Marshal(name)
	return string(quoted)
}

func schemaType(value any, depth int) string {
	if depth > 32 {
		return "unknown"
	}
	if allow, ok := value.(bool); ok && !allow {
		return "never"
	}
	schema, ok := value.(map[string]any)
	if !ok {
		return "unknown"
	}
	if value, ok := schema["const"]; ok {
		literal, _ := json.Marshal(value)
		return string(literal)
	}
	if values, ok := schema["enum"].([]any); ok {
		if len(values) == 0 {
			return "never"
		}
		terms := make([]string, 0, len(values))
		for _, value := range values {
			literal, _ := json.Marshal(value)
			terms = append(terms, string(literal))
		}
		return strings.Join(terms, " | ")
	}
	if kinds, ok := schema["type"].([]any); ok && len(kinds) > 0 {
		terms := make([]string, 0, len(kinds))
		for _, kind := range kinds {
			name, _ := kind.(string)
			terms = append(terms, kindType(name, schema, depth))
		}
		return strings.Join(terms, " | ")
	}
	kind, _ := schema["type"].(string)
	return kindType(kind, schema, depth)
}

func kindType(kind string, schema map[string]any, depth int) string {
	switch kind {
	case "null", "string", "boolean":
		return kind
	case "integer", "number":
		return "number"
	case "array":
		return "Array<" + schemaType(schema["items"], depth+1) + ">"
	case "object":
		return objectType(schema, depth)
	default:
		return "unknown"
	}
}

func objectType(schema map[string]any, depth int) string {
	props, _ := schema["properties"].(map[string]any)
	keys := make(map[string]bool, len(props))
	for name := range props {
		keys[name] = false
	}
	required, _ := schema["required"].([]any)
	for _, item := range required {
		if name, ok := item.(string); ok {
			keys[name] = true
		}
	}
	additional := schema["additionalProperties"]
	allowExtra, isBool := additional.(bool)
	disallowExtra := isBool && !allowExtra
	if len(keys) == 0 {
		if disallowExtra {
			return "Record<string, never>"
		}
		return "Record<string, " + schemaType(additional, depth+1) + ">"
	}
	members := make([]string, 0, len(keys)+1)
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		name := propertyName(key)
		if !keys[key] {
			name += "?"
		}
		members = append(members, name+": "+schemaType(props[key], depth+1)+";")
	}
	if !disallowExtra {
		// A TS index signature also applies to named properties. Use unknown
		// so extra properties never invalidate an explicitly typed field.
		members = append(members, "[key: string]: unknown;")
	}
	return "{ " + strings.Join(members, " ") + " }"
}
