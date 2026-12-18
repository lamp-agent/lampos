package engine

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/plan"

	"github.com/lamp-agent/lampos/providers"
)

type activePlanKey struct{}
type durablePlanKey struct{}
type planProjection struct {
	ledger *plan.Ledger
	verify bool
	report *plan.VerificationReport
}

func (p planProjection) message() []providers.Message {
	if p.ledger == nil {
		return nil
	}
	// Preserve the provider's user-role rendering without attributing a
	// server-generated reminder to the owner.
	return []providers.Message{{Role: api.User, TrustLevel: api.TrustedSystem, Parts: []providers.Part{{Text: p.ledger.ReminderWithReport(p.verify, p.report)}}}}
}

const planFields = `"item_id":{"type":"string","pattern":"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$"},"status":{"type":"string","enum":["pending","in_progress","completed","blocked","skipped"]},"outcome_note":{"type":"string","maxLength":1024}`

var planTools = []providers.ToolDefinition{
	{Name: "plan_write", Description: "Create or replace this run's ordered work plan. Use expected_revision 0 for a new plan. Items default to required and pending.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["expected_revision","goal","items"],"properties":{"expected_revision":{"type":"integer","minimum":0},"goal":{"type":"string","minLength":1,"maxLength":1024},"items":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","additionalProperties":false,"required":["item_id","title"],"properties":{` + planFields + `,"title":{"type":"string","minLength":1,"maxLength":256},"required":{"type":"boolean"},"assigned_agent_id":{"type":"string"},"acceptance_criteria":{"type":"string","maxLength":512},"required_tool":{"type":"string","maxLength":128},"require_artifact":{"type":"boolean"}}}}}}`)},
	{Name: "plan_update", Description: "Update plan items at an expected revision. Explain blocked or skipped items in outcome_note.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["expected_revision","changes"],"properties":{"expected_revision":{"type":"integer","minimum":1},"changes":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","additionalProperties":false,"required":["item_id"],"properties":{` + planFields + `}}}}}`)},
}

func (s *runStep) updatePlan(ctx context.Context, c providers.ToolCall) error {
	var next *plan.Ledger
	var err error
	switch c.Name {
	case "plan_write":
		var w plan.Write
		if err = parseArgs(c.Arguments, &w); err == nil {
			next, err = plan.Replace(s.c.Plan, s.session.ID, s.run.ID, w)
		}
	case "plan_update":
		var u plan.Update
		if err = parseArgs(c.Arguments, &u); err == nil {
			next, err = plan.Modify(s.c.Plan, u)
		}
	}
	if err != nil {
		return s.toolError(ctx, c, err)
	}
	s.pendingPlan = next
	s.c.Plan = next
	raw, _ := json.Marshal(map[string]int{"revision": next.Revision})
	return s.finishTool(ctx, c, raw, activity{})
}
