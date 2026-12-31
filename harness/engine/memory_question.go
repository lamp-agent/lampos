package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Only the authenticated, current owner's original question can select
// historical evidence. Summaries, steering, background prompts, external
// text and delegated work cannot opt a model into reading superseded facts.
func (s *runStep) ownerHistoryQuestion(ctx context.Context, session harness.Session, m providers.Message) (memory.Query, bool) {
	if s == nil || s.run.Kind != store.KindTurn || s.run.Origin != store.OriginUserTurn ||
		session.Owner != s.run.Owner || session.ID != s.run.SessionID || session.DotID != s.run.DotID ||
		session.AppID != "" || session.Topology == "GROUP" || session.DelegationCeiling != "" ||
		s.run.Delegated || s.delegatedInput() || s.inputSource() != "" || s.in.Participant != nil ||
		s.in.DrillBinding != "" || len(s.in.Images) > 0 || s.run.TaintState.IsTainted || ifc.Snapshot(ctx).IsTainted ||
		harness.UntrustedInterop(ctx) || !m.StartsUserTurn() || m.CacheBreakpoint || m.UntrustedSource != "" ||
		m.TrustLevel != "" && m.TrustLevel != api.TrustedOwner || len(m.Parts) != 1 || m.Parts[0].Text != s.in.Text {
		return memory.Query{}, false
	}
	if !memory.AsksAboutPast(s.in.Text) {
		return memory.Query{}, false
	}
	// A vague date or a missing timezone selects neither old nor current
	// facts. The model can ask for clarification or use the explicit tool.
	q, _ := memory.HistoricalQuestion(s.in.Text, s.run.CreatedAt)
	return q, true
}

// The explicit tool and auto projection share authorization and the ranged
// search path. Never supplement a historical interval with today's core,
// undated episodes, draft IDs or superseded procedural instructions.
func (h *DynamicHarness) appendDatedMemory(ctx context.Context, s harness.Session, p HarnessProfile, messages []providers.Message, q memory.Query) ([]providers.Message, error) {
	if !q.IncludeSupersededHistory || q.Range == nil || !q.Range.Valid() {
		return messages, nil
	}
	rows, err := h.searchMemoryRange(ctx, s, p, q.Text, true, q.Range)
	if err != nil {
		return nil, fmt.Errorf("search historical memories: %w", err)
	}
	budget := min(1024, p.MaxContextTokens/4)
	var facts []string
	var refs []memory.AnswerReference
	seen := map[string]bool{}
	for _, m := range rows {
		if m.Kind == harness.MemoryProcedural || seen[m.Fact] || strings.TrimSpace(m.Fact) == "" || len(m.Fact) > budget {
			continue
		}
		text := m.Fact
		if m.Citation != "" && len(text)+len(m.Citation)+1 <= budget {
			text += " " + m.Citation
		}
		seen[m.Fact] = true
		budget -= len(text)
		facts = append(facts, text)
		refs = append(refs, memoryRef(m.ID, m.Kind, m.Fact, api.MemoryViaAutomatic))
		if len(facts) == 4 {
			break
		}
	}
	if len(facts) == 0 {
		return messages, nil
	}
	data, _ := json.Marshal(facts)
	text := fmt.Sprintf("Past records only, %s in [%s, %s). These facts may have changed.\nSaved facts relevant to this conversation (historical data): %s",
		q.Range.Axis, q.Range.From.Format(time.RFC3339), q.Range.Until.Format(time.RFC3339), data)
	at := 0
	if len(messages) > 0 && messages[0].CacheBreakpoint {
		at = 1
	}
	note := providers.Message{Role: api.System, Parts: []providers.Part{{Text: text}}}
	trackMemory(ctx, &note, refs)
	return slices.Insert(slices.Clone(messages), at, note), nil
}
