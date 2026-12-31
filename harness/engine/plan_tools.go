package engine

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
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

func (s *runStep) trackPlanWrites(ctx context.Context) context.Context {
	if repo, ok := s.h.cfg.Artifacts.(*artifacts.Repository); ok && (s.c.Plan != nil || s.profile.grants("plan_write")) {
		return repo.TrackToolWrites(ctx, s.session.Owner, s.session.ID)
	}
	return ctx
}

// The output journal already identifies host offloads and generated media.
// For small inline results require a registration by this very dispatch as
// well as the returned reference. Never promote it to a public output grant.
func (s *runStep) planOutput(ctx context.Context, raw json.RawMessage) string {
	if s.toolFailed {
		return ""
	}
	if s.outputArtifact != "" {
		return s.outputArtifact
	}
	if !bytes.Contains(raw, []byte(`"artifact_uri"`)) {
		return ""
	}
	repo, ok := s.h.cfg.Artifacts.(*artifacts.Repository)
	if !ok || s.c.Plan == nil && !s.profile.grants("plan_write") {
		return ""
	}
	var ref struct {
		URI string `json:"artifact_uri"`
	}
	if json.Unmarshal(raw, &ref) != nil {
		return ""
	}
	if id, valid := api.ParseArtifactURI(ref.URI); valid && repo.ToolWrote(ctx, s.session.Owner, s.session.ID, id) {
		return id
	}
	return ""
}

func extractPlanReceipts(events []harness.SessionEvent, originSeq uint64) []plan.ReceiptSummary {
	var batchID string
	var proposal harness.SessionEvent
	var toolNames map[string]string
	var receipts []plan.ReceiptSummary
	for _, e := range events {
		if originSeq > 0 && e.Seq < originSeq {
			continue
		}
		if e.Modality != api.ToolUse || e.SourceSessionID != "" {
			continue
		}
		if e.Role == api.Assistant {
			toolNames = nil
		}
		var payload eventPayload
		if json.Unmarshal(e.Tool, &payload) != nil || payload.Role != e.Role || payload.Version != 1 {
			continue
		}
		if e.Role == api.Assistant {
			// Call IDs are local to one assistant batch. Results may arrive in
			// any order, but an ambiguous or already consumed ID proves nothing.
			batchID = payload.BatchID
			proposal = e
			toolNames = make(map[string]string, len(payload.ToolCalls))
			for _, c := range payload.ToolCalls {
				if _, duplicate := toolNames[c.ID]; duplicate {
					toolNames[c.ID] = ""
					continue
				}
				toolNames[c.ID] = c.Name
			}
			continue
		}
		if e.Role == api.Tool && batchID == payload.BatchID && payload.ToolCallID != "" {
			if e.Owner != proposal.Owner || e.SessionID != proposal.SessionID || e.DotID != proposal.DotID {
				continue
			}
			name := toolNames[payload.ToolCallID]
			if name == "" {
				continue
			}
			delete(toolNames, payload.ToolCallID)
			txt := compaction.JoinMessageText(payload.Message)
			uri := ""
			if batchID != "" && payload.OutputArtifact != "" {
				candidate := artifacts.URI(payload.OutputArtifact)
				if _, valid := api.ParseArtifactURI(candidate); valid {
					uri = candidate
				}
			}
			var result struct {
				Status string `json:"status"`
			}
			_ = json.Unmarshal([]byte(txt), &result)
			succeeded := txt != ""
			switch result.Status {
			case "REJECTED", "DEFERRED_FOR_SKILL_GUIDANCE", "ERROR":
				succeeded = false
			}
			receipts = append(receipts, plan.ReceiptSummary{
				ToolName:    name,
				ArtifactURI: uri,
				Succeeded:   succeeded,
			})
		}
	}
	return receipts
}
