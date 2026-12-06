package catalog

import "encoding/json"

// The host validates the model's normalized response, then replaces detail
// with its own scoped artifact reference. Model-supplied URIs are inadmissible.
const outputSchema = `{
 "type":"object","additionalProperties":false,
 "required":["status","confidence","executive_summary","citations"],
 "properties":{
  "status":{"type":"string","minLength":1,"maxLength":64,"pattern":"\\S"},
  "confidence":{"type":"number","minimum":0,"maximum":1},
  "executive_summary":{"type":"string","minLength":1,"pattern":"\\S"},
  "citations":{"type":"array","maxItems":16,"items":{"type":"string","minLength":1,"maxLength":2048,"pattern":"\\S"}},
  "detail":{"type":"string"}
 }
}`

func inputSchema(id string) (json.RawMessage, error) {
	type object = map[string]any
	required := []string{"task"}
	artifacts := object{"type": "array", "maxItems": 16, "uniqueItems": true, "items": object{"type": "string", "maxLength": 256, "pattern": "\\S"}}
	constraints := object{"type": "object"}
	switch id {
	case "sys.travel-planner":
		required = append(required, "constraints")
		constraints["required"] = []string{"max_budget_cents"}
		constraints["additionalProperties"] = false
		clock := object{"type": "string", "pattern": "^([01][0-9]|2[0-3]):[0-5][0-9]$"}
		constraints["properties"] = object{
			"max_budget_cents":    object{"type": "integer", "minimum": 0, "maximum": 1000000000000},
			"min_transit_minutes": object{"type": "integer", "minimum": 0, "maximum": 1440},
			"required_pois":       object{"type": "array", "uniqueItems": true, "maxItems": 256, "items": object{"type": "string", "pattern": "\\S", "maxLength": 160}},
			"poi_windows": object{"type": "object", "maxProperties": 256, "additionalProperties": object{
				"type": "object", "required": []string{"opens", "closes"}, "additionalProperties": false,
				"properties": object{"opens": clock, "closes": clock},
			}},
		}
	case "sys.data-analyst":
		required = append(required, "constraints", "artifact_ids")
		artifacts["minItems"], artifacts["maxItems"] = 1, 1
		constraints["required"] = []string{"format", "column"}
		constraints["additionalProperties"] = false
		ident := object{"type": "string", "pattern": "^[A-Za-z_][A-Za-z_0-9]{0,62}$"}
		constraints["properties"] = object{
			"format": object{"enum": []string{"csv", "json", "sqlite"}},
			"column": object{"type": "string", "pattern": "\\S", "maxLength": 128},
			"table":  ident,
		}
		constraints["if"] = object{"properties": object{"format": object{"const": "sqlite"}}}
		constraints["then"] = object{"required": []string{"table"}, "properties": object{"column": ident}}
		constraints["else"] = object{"not": object{"required": []string{"table"}}}
	}
	return json.Marshal(object{
		"type": "object", "required": required, "additionalProperties": false,
		"properties": object{
			"task":        object{"type": "string", "pattern": "\\S", "maxLength": 16000},
			"constraints": constraints, "artifact_ids": artifacts, "context": object{"type": "object"},
		},
	})
}
