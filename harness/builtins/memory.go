package builtins

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/providers"
)

// SaveMemoryDefinition describes the owner-scoped memory write tool.
func SaveMemoryDefinition() providers.ToolDefinition {
	return providers.ToolDefinition{Name: "save_memory", Description: "Save a user fact or preference. It stays with this agent by default. USER_GLOBAL makes it available to other agents of this user.", Parameters: json.RawMessage(`{"type":"object","properties":{"fact":{"type":"string","minLength":1,"maxLength":8192},"scope":{"type":"string","enum":["AGENT_SCOPED","USER_GLOBAL"]}},"required":["fact"],"additionalProperties":false}`)}
}

// SearchMemoryDefinitions keeps both search aliases in their original order.
func SearchMemoryDefinitions() []providers.ToolDefinition {
	return []providers.ToolDefinition{
		memorySearchDefinition("search_memory"),
		memorySearchDefinition("memory_search"),
	}
}

func memorySearchDefinition(name string) providers.ToolDefinition {
	return providers.ToolDefinition{
		Name:        name,
		Description: "Find active facts by topic. Opt into superseded history for prior values. Use at most one time filter. Use evidence for when the user said something (requires source events), valid for when a fact held, or recorded for when memory was saved. Keep relative dates out of the topic. Ask for the user's timezone if unknown.",
		Parameters: json.RawMessage(`{"type":"object","required":["query"],"properties":{
			"query":{"type":"string","minLength":1,"maxLength":512},
			"include_superseded_history":{"type":"boolean"},
			"time_range":{"type":"object","description":"RFC3339 from inclusive to until exclusive, at most 366 days.","required":["axis","from","until"],"properties":{
				"axis":{"type":"string","enum":["valid","recorded","evidence"]},
				"from":{"type":"string"},"until":{"type":"string"}
			},"additionalProperties":false},
			"relative_range":{"type":"object","required":["axis","period","timezone"],"properties":{
				"axis":{"type":"string","enum":["valid","recorded","evidence"]},
				"period":{"type":"string","minLength":1,"maxLength":32,"description":"today, yesterday, this week, last week, or this/last plus a weekday. Weeks start Monday. last Tuesday and 上周二 both mean Tuesday of the previous calendar week."},
				"timezone":{"type":"string","minLength":1,"maxLength":64,"description":"User's explicit IANA time zone such as Asia/Shanghai or America/New_York, or UTC."}
			},"additionalProperties":false}
		},"additionalProperties":false}`),
	}
}
