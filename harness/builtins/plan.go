package builtins

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/providers"
)

const planFields = `"item_id":{"type":"string","pattern":"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$"},"status":{"type":"string","enum":["pending","in_progress","completed","blocked","skipped"]},"outcome_note":{"type":"string","maxLength":1024}`

// PlanTools returns the ordered plan ledger tool definitions.
func PlanTools() []providers.ToolDefinition {
	return []providers.ToolDefinition{
		{Name: "plan_write", Description: "Create or replace this run's ordered work plan. Use expected_revision 0 for a new plan. Items default to required and pending.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["expected_revision","goal","items"],"properties":{"expected_revision":{"type":"integer","minimum":0},"goal":{"type":"string","minLength":1,"maxLength":1024},"items":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","additionalProperties":false,"required":["item_id","title"],"properties":{` + planFields + `,"title":{"type":"string","minLength":1,"maxLength":256},"required":{"type":"boolean"},"assigned_agent_id":{"type":"string"},"acceptance_criteria":{"type":"string","maxLength":512},"required_tool":{"type":"string","maxLength":128},"require_artifact":{"type":"boolean"}}}}}}`)},
		{Name: "plan_update", Description: "Update plan items at an expected revision. Explain blocked or skipped items in outcome_note.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["expected_revision","changes"],"properties":{"expected_revision":{"type":"integer","minimum":1},"changes":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","additionalProperties":false,"required":["item_id"],"properties":{` + planFields + `}}}}}`)},
	}
}

// ReminderMessage projects the current plan at the tail of a model request.
func ReminderMessage(ledger *plan.Ledger, verify bool, report *plan.VerificationReport) []providers.Message {
	if ledger == nil {
		return nil
	}
	// Preserve the provider's user-role rendering without attributing a
	// server-generated reminder to the owner.
	return []providers.Message{{Role: api.User, TrustLevel: api.TrustedSystem, Parts: []providers.Part{{Text: ledger.ReminderWithReport(verify, report)}}}}
}

// ApplyWrite decodes a replacement plan and checks its expected revision.
func ApplyWrite(current *plan.Ledger, sessionID, runID, args string) (*plan.Ledger, error) {
	var w plan.Write
	if err := ParseArgs(args, &w); err != nil {
		return nil, err
	}
	return plan.Replace(current, sessionID, runID, w)
}

// ApplyUpdate decodes changes and applies them to the expected plan revision.
func ApplyUpdate(current *plan.Ledger, args string) (*plan.Ledger, error) {
	var u plan.Update
	if err := ParseArgs(args, &u); err != nil {
		return nil, err
	}
	return plan.Modify(current, u)
}
