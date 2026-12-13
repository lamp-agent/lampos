package evolution

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ValidAnswerSchema is the publication contract shared by creator evaluations
// and the Arena. The schema stays in the oracle. Only a small, closed subset
// is accepted, with no references, patterns, custom vocabularies or recursion.
func ValidAnswerSchema(raw string) bool {
	if !validFixtureObject(raw, 4096) {
		return false
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	var root map[string]any
	if d.Decode(&root) != nil || root["type"] != "object" {
		return false
	}
	budget := 64
	return validSchemaNode(root, 1, &budget)
}

// ValidAnswerJSON also accepts scalar JSON. Such a value is a shape mismatch
// against the root object, distinct from an ambiguous or invalid document.
func ValidAnswerJSON(raw string) bool {
	return len(raw) <= 8<<20 && strictDocument(raw)
}

func schemaBound(obj map[string]any, key string, low, high, fallback int) (int, bool) {
	v, present := obj[key]
	if !present {
		return fallback, true
	}
	number, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(number.String())
	return n, err == nil && n >= low && n <= high
}

func validSchemaNode(value any, depth int, budget *int) bool {
	node, ok := value.(map[string]any)
	if !ok || depth > 5 || *budget == 0 {
		return false
	}
	*budget--
	kind, ok := node["type"].(string)
	if !ok {
		return false
	}
	// Removing recognized keywords from this private decoded copy avoids
	// accepting e.g. a misspelt required field as an unconstrained property.
	only := func(keys ...string) bool {
		for _, key := range keys {
			delete(node, key)
		}
		return len(node) == 1 // type
	}
	switch kind {
	case "object":
		fields, _ := node["properties"].(map[string]any)
		required, _ := node["required"].([]any)
		if len(fields) < 1 || len(fields) > 32 || len(required) < 1 || len(required) > len(fields) ||
			node["additionalProperties"] != false {
			return false
		}
		seen := make(map[string]bool, len(required))
		for _, item := range required {
			name, valid := item.(string)
			if !valid || fields[name] == nil || seen[name] {
				return false
			}
			seen[name] = true
		}
		for name, sub := range fields {
			if name == "" || len(name) > 80 || strings.TrimSpace(name) != name || strings.ContainsRune(name, 0) ||
				!validSchemaNode(sub, depth+1, budget) {
				return false
			}
		}
		return only("properties", "required", "additionalProperties")
	case "array":
		maximum, valid := schemaBound(node, "maxItems", 1, 64, 0)
		_, validMin := schemaBound(node, "minItems", 0, maximum, 0)
		return valid && maximum > 0 && validMin && validSchemaNode(node["items"], depth+1, budget) &&
			only("items", "minItems", "maxItems")
	case "string":
		minimum, validMin := schemaBound(node, "minLength", 0, 4096, 0)
		maximum, validMax := schemaBound(node, "maxLength", minimum, 4096, 4096)
		if !validMin || !validMax {
			return false
		}
		var choices []any
		if v, present := node["enum"]; present {
			choices, _ = v.([]any)
			if len(choices) < 1 || len(choices) > 32 {
				return false
			}
		}
		if v, present := node["const"]; present {
			if choices != nil {
				return false
			}
			choices = []any{v}
		}
		seen := make(map[string]bool, len(choices))
		for _, choice := range choices {
			s, valid := choice.(string)
			n := utf8.RuneCountInString(s)
			if !valid || seen[s] || n < minimum || n > maximum {
				return false
			}
			seen[s] = true
		}
		return only("minLength", "maxLength", "enum", "const")
	case "boolean":
		if v, present := node["const"]; present {
			if _, ok := v.(bool); !ok {
				return false
			}
		}
		return only("const")
	case "number", "integer":
		const bound = 1_000_000_000
		minimum, validMin := schemaBound(node, "minimum", -bound, bound, -bound)
		_, validMax := schemaBound(node, "maximum", minimum, bound, bound)
		return validMin && validMax && only("minimum", "maximum")
	default:
		return false
	}
}
