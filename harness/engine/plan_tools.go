package engine

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/builtins"
	"github.com/lamp-agent/lampos/harness/compaction"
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

func (s *runStep) updatePlan(ctx context.Context, c providers.ToolCall) error {
	var next *plan.Ledger
	var err error
	switch c.Name {
	case "plan_write":
		next, err = builtins.ApplyWrite(s.c.Plan, s.session.ID, s.run.ID, c.Arguments)
	case "plan_update":
		next, err = builtins.ApplyUpdate(s.c.Plan, c.Arguments)
	}
	if err != nil {
		return s.toolError(ctx, c, err)
	}
	s.pendingPlan = next
	s.c.Plan = next
	raw, _ := json.Marshal(map[string]int{"revision": next.Revision})
	return s.finishTool(ctx, c, raw, activity{})
}

func extractPlanReceipts(events []harness.SessionEvent, originSeq uint64) []plan.ReceiptSummary {
	toolNames := make(map[string]string)
	var receipts []plan.ReceiptSummary
	for _, e := range events {
		if originSeq > 0 && e.Seq < originSeq {
			continue
		}
		if e.Modality != api.ToolUse {
			continue
		}
		var payload eventPayload
		if json.Unmarshal(e.Tool, &payload) != nil {
			continue
		}
		if e.Role == api.Assistant {
			for _, c := range payload.ToolCalls {
				toolNames[c.ID] = c.Name
			}
			continue
		}
		if e.Role == api.Tool {
			txt := compaction.JoinMessageText(payload.Message)
			uri := ""
			if idx := strings.Index(txt, "artifact://"); idx >= 0 {
				rest := txt[idx:]
				end := strings.IndexAny(rest, " \t\n\r\"'`,)]}>")
				if end > 0 {
					uri = rest[:end]
				} else {
					uri = rest
				}
			}
			receipts = append(receipts, plan.ReceiptSummary{
				ToolName:    toolNames[payload.ToolCallID],
				ArtifactURI: uri,
				Succeeded:   compaction.IsToolReceiptSuccess(txt),
			})
		}
	}
	return receipts
}
