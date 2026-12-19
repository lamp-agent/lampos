package builtins

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/providers"
)

// WakeupTools returns definitions for session timers and reminders.
func WakeupTools() []providers.ToolDefinition {
	return []providers.ToolDefinition{
		{Name: "schedule_wakeup", Description: "Schedule an independent future reminder with an instruction, or use sleep mode to suspend this run until wake_at.", Parameters: json.RawMessage(`{"type":"object","required":["wake_at"],"properties":{"wake_at":{"type":"string","format":"date-time"},"mode":{"type":"string","enum":["reminder","sleep"]},"instruction":{"type":"string","maxLength":8192}},"additionalProperties":false}`)},
		{Name: "list_wakeups", Description: "List reminder timers owned by this participant in this session. Pass the last trigger ID as after to continue.", Parameters: json.RawMessage(`{"type":"object","properties":{"after":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50}},"additionalProperties":false}`)},
		{Name: "cancel_wakeup", Description: "Cancel a future reminder by its trigger ID and observed revision.", Parameters: json.RawMessage(`{"type":"object","required":["trigger_id","revision"],"properties":{"trigger_id":{"type":"string"},"revision":{"type":"integer","minimum":1}},"additionalProperties":false}`)},
	}
}

// IsWakeupTool identifies tools that require a run-bound timer control.
func IsWakeupTool(name string) bool {
	return name == "schedule_wakeup" || name == "list_wakeups" || name == "cancel_wakeup"
}
