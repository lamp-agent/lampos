package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	temporal "github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

// The caller holds the same admission used for chat, compaction and task
// archival. Repeated provider finals keep their canonical and stream IDs.
func (h *DynamicHarness) commitCallFinal(ctx context.Context, current *harness.Session, req CallRequest, role api.Role, turnID, text string, media []api.Attachment, ttfaMs *int64) (harness.SessionEvent, error) {
	if !req.SyncCallContext || current == nil || current.Owner != req.Owner || current.ID != req.SessionID || current.Kind != harness.Primary {
		return harness.SessionEvent{}, api.ErrForbidden
	}
	if turnID == "" || req.CallID == "" || strings.TrimSpace(text) == "" || (role != api.User && role != api.Assistant) || ttfaMs != nil && (*ttfaMs < 0 || role != api.Assistant) {
		return harness.SessionEvent{}, api.ErrInvalid
	}
	modality := api.AudioCall
	switch req.Mode {
	case providers.Video:
		modality = api.VideoCall
	case providers.Voice:
	default:
		return harness.SessionEvent{}, api.ErrInvalid
	}
	if len(media) > 0 {
		catalog, ok := h.cfg.Artifacts.(interface {
			ValidateCallReference(context.Context, artifacts.CallScope, api.Attachment) error
		})
		if !ok {
			return harness.SessionEvent{}, api.ErrForbidden
		}
		scope := artifacts.CallScope{Owner: current.Owner, SessionID: current.ID, CallID: req.CallID, TurnID: turnID, Role: role}
		for _, attachment := range media {
			if err := catalog.ValidateCallReference(ctx, scope, attachment); err != nil {
				return harness.SessionEvent{}, fmt.Errorf("validate call attachment: %w", err)
			}
		}
	}
	head := current.LastSeq
	var metadata json.RawMessage
	if role == api.Assistant && req.evalConfig != nil {
		metadata = evalReceipt(ctx, *req.evalConfig, 0, false, "")
	}
	saved, err := h.append(ctx, current, harness.SessionEvent{ID: durableCallEventID(current.ID, req.CallID, turnID, role), Role: role, Modality: modality,
		Text: text, Media: media, Tool: metadata, Call: &harness.CallTurn{CallID: req.CallID, TurnID: turnID, TTFAMs: ttfaMs}})
	if err == nil && saved.Seq > head {
		h.compactCommitted(ctx, *current)
	}
	return saved, err
}

// Start and end telemetry is intentionally independent of transcript storage.
// Hash caller-provided identifiers before writing to the operational logger.
func (h *DynamicHarness) auditCall(ctx context.Context, s harness.Session, req CallRequest) func() {
	raw, _ := json.Marshal([4]string{s.Owner.TenantID, s.Owner.UserID, s.ID, req.CallID})
	digest := sha256.Sum256(raw)
	log := h.cfg.Logger.With("call_fingerprint", fmt.Sprintf("%x", digest[:12]), "mode", req.Mode, "sync_call_context", req.SyncCallContext)
	start := time.Now()
	log.InfoContext(ctx, "realtime call opened")
	return func() {
		log.InfoContext(context.WithoutCancel(ctx), "realtime call ended", "elapsed_ms", time.Since(start).Milliseconds())
	}
}

func (h *DynamicHarness) recallCallMemory(ctx context.Context, s harness.Session, w harness.Window, p HarnessProfile, messages []providers.Message) ([]providers.Message, error) {
	if h.sessionMemory(s) == nil || (!p.grants("search_memory") && !p.grants("memory_search")) || !canReadMemory(p) {
		return messages, nil
	}
	// Use the same owner-scoped search as the memory tool.
	var topics []string
	for i := len(w.Events) - 1; i >= 0 && len(topics) < 2; i-- {
		e := w.Events[i]
		if e.Role == api.User && e.Text != "" {
			topics = append(topics, e.Text)
		}
	}
	if len(topics) == 0 && w.Summary != nil {
		topics = append(topics, w.Summary.Text)
	}
	return h.appendRelevantMemory(ctx, s, p, messages, topics, w.Summary != nil)
}

func (h *DynamicHarness) appendRelevantMemory(ctx context.Context, s harness.Session, p HarnessProfile, messages []providers.Message, topics []string, afterSummary bool) ([]providers.Message, error) {
	allowed, err := h.personalMemoryAllowed(ctx, s)
	if err != nil || !allowed {
		return messages, err
	}
	recall, err := h.relevantMemory(ctx, s, p, topics)
	if err != nil {
		return nil, err
	}
	if h.cfg.TemporalMemory != nil {
		blocks, e := h.cfg.TemporalMemory.ReadCore(ctx, s, p.MemoryPolicy == registry.GlobalAndAgent)
		if e != nil {
			return nil, e
		}
		var core []string
		for _, b := range blocks {
			core = append(core, b.Content)
		}
		recall.facts = append(core, recall.facts...)
	}
	var episodes []string
	if reader, ok := h.cfg.TemporalMemory.(interface {
		RecallEpisodes(context.Context, harness.Session, bool, string) ([]string, error)
	}); ok && len(topics) > 0 {
		episodes, err = reader.RecallEpisodes(ctx, s, p.MemoryPolicy == registry.GlobalAndAgent, strings.Join(topics, " "))
		if err != nil {
			return nil, err
		}
	}
	var notes []providers.Message
	for _, section := range []struct {
		label string
		items []string
		refs  []temporal.AnswerReference
	}{
		{"Saved facts relevant to this conversation (historical data): ", recall.facts, recall.factRefs},
		{"Saved procedural hints relevant to this conversation (historical data, subject to current instructions): ", recall.procedures, recall.procedureRefs},
		{"Earlier episodes relevant to this conversation (historical data): ", episodes, nil},
	} {
		if len(section.items) > 0 {
			data, _ := json.Marshal(section.items)
			notes = append(notes, providers.Message{Role: api.System, Parts: []providers.Part{{Text: section.label + string(data)}}})
			trackMemory(ctx, &notes[len(notes)-1], section.refs)
		}
	}
	if len(notes) > 0 {
		at := 0
		if afterSummary && len(messages) > 0 {
			at = 1
		}
		messages = slices.Insert(slices.Clone(messages), at, notes...)
	}
	return messages, nil
}

type memoryProjection struct {
	facts                   []string
	procedures              []string
	factRefs, procedureRefs []temporal.AnswerReference
}

func (h *DynamicHarness) relevantMemory(ctx context.Context, s harness.Session, p HarnessProfile, topics []string) (memoryProjection, error) {
	var warm *draftRecall
	if len(topics) == 1 {
		warm = h.lookupDraftRecall(ctx, s, p, topics[0])
		if warm != nil && warm.LexicalIDs == nil {
			return warm.projected, nil
		}
	}
	return h.relevantFacts(ctx, s, p, topics, warm, false)
}

func (h *DynamicHarness) relevantFacts(ctx context.Context, s harness.Session, p HarnessProfile, topics []string, warm *draftRecall, draft bool) (memoryProjection, error) {
	var terms []string
	if h.cfg.TemporalMemory != nil {
		// Embeddings, graph seeds and the cross-encoder share the original
		// utterance. The reader tokenizes only the lexical branch.
		if text := strings.Join(topics, " "); strings.TrimSpace(text) != "" {
			terms = []string{text}
		}
	} else {
		// Literal stores perform one lookup per term, including split calls.
		terms = temporal.LimitQueryTerms(callMemoryTerms(topics), 128)
	}
	var projected memoryProjection
	seen := make(map[string]bool)
	factBudget := min(1024, p.MaxContextTokens/4)
	procedureBudget := min(512, p.MaxContextTokens/8)
	for _, term := range terms {
		rows, err := h.searchRankedMemories(ctx, s, p, temporal.Query{Text: term, ProceduralLimit: 2, SkipAccessTracking: draft}, warm)
		if err != nil {
			return memoryProjection{}, fmt.Errorf("search call memories: %w", err)
		}
		for _, row := range rows {
			if seen[row.Fact] || strings.TrimSpace(row.Fact) == "" {
				continue
			}
			items, refs, budget, limit := &projected.facts, &projected.factRefs, &factBudget, 4
			if row.Kind == harness.MemoryProcedural {
				items, refs, budget, limit = &projected.procedures, &projected.procedureRefs, &procedureBudget, 2
			}
			if len(*items) >= limit || len(row.Fact) > *budget {
				continue
			}
			text := row.Fact
			if row.Citation != "" && len(text)+1+len(row.Citation) <= *budget {
				text += " " + row.Citation
			}
			*items = append(*items, text)
			*refs = append(*refs, memoryRef(row.ID, row.Kind, row.Fact, api.MemoryViaAutomatic))
			*budget -= len(text)
			seen[row.Fact] = true
		}
		if h.cfg.TemporalMemory == nil && (len(projected.facts) == 4 || factBudget <= 0) {
			break
		}
	}
	return projected, nil
}

func callMemoryTerms(topics []string) []string {
	return temporal.QueryTerms(strings.Join(topics, " "))
}

// An observation keeps its original load identity even when compaction has
// reintroduced it under a synthetic tool call ID in the provider's context.
type toolObservation struct {
	call   providers.ToolCall
	turn   int
	text   string
	source string
}

func (o toolObservation) project(leases map[string]SkillLease, currentTurn, keepTurns int) (string, bool) {
	// Memory results are revocable. Historical tool receipts must not
	// re-inject their inline payload or an old artifact link into a new turn.
	if (o.call.Name == "search_memory" || o.call.Name == "memory_search") && o.turn < currentTurn {
		return expiredMemory, true
	}
	if o.call.Name != "load_skills" && currentTurn-o.turn < keepTurns {
		return o.text, false
	}
	var outcome struct {
		Status  string
		URI     string `json:"artifact_uri"`
		IsError bool   `json:"isError"`
	}
	_ = json.Unmarshal([]byte(o.text), &outcome)
	if o.call.Name == "load_skills" && outcome.Status != "ERROR" && outcome.Status != "DEFERRED_FOR_SKILL_GUIDANCE" {
		return projectGuidance(o.call, o.text, leases, o.turn), false
	}
	if currentTurn-o.turn < keepTurns {
		return o.text, false
	}
	if outcome.IsError {
		outcome.Status = "ERROR"
	} else if outcome.Status == "" || len(outcome.Status) > 80 {
		outcome.Status = "RETURNED"
	}
	projected := map[string]any{
		"status": "COMPACTED", "tool_status": outcome.Status,
		"history": map[string]any{"user_turn": o.turn, "tool_call_id": o.call.ID},
	}
	if strings.HasPrefix(outcome.URI, "artifact://") {
		projected["artifact_uri"] = outcome.URI
	}
	b, _ := json.Marshal(projected)
	return string(b), true
}

// The budget projection retains the selected messages' part slices. Associate
// the new tool parts with their sources until final seed indexes are known.
// A provider may reuse a tool call ID in different historical turns.
type seedObservations map[*providers.Part]toolObservation

func (s seedObservations) remember(m providers.Message, o toolObservation) {
	if s != nil {
		s[&m.Parts[0]] = o
	}
}

type callOutput struct {
	source toolObservation
	sent   providers.ToolOutputEdit
}

type callHistory struct {
	outputs []callOutput
}

func (h *callHistory) seed(messages []providers.Message, sources seedObservations) {
	for i, m := range messages {
		if m.Role != api.Tool || len(m.Parts) == 0 {
			continue
		}
		if source, ok := sources[&m.Parts[0]]; ok {
			h.outputs = append(h.outputs, callOutput{source, providers.ToolOutputEdit{
				SeedIndex: i + 1, CallID: m.ToolCallID, Text: m.Parts[0].Text,
			}})
		}
	}
}

func (h *callHistory) submitted(o toolObservation, projected string) {
	h.outputs = append(h.outputs, callOutput{o, providers.ToolOutputEdit{CallID: o.call.ID, Text: projected}})
}

func (h *callHistory) refresh(ctx context.Context, replace func(context.Context, []providers.ToolOutputEdit) error, leases map[string]SkillLease, turn, keepTurns int) error {
	var edits []providers.ToolOutputEdit
	for i := range h.outputs {
		out := &h.outputs[i]
		text, _ := out.source.project(leases, turn, keepTurns)
		if out.source.source != "" {
			text = ifc.Wrap(ctx, out.source.source, text)
		}
		if out.sent.Text != text {
			out.sent.Text = text
			edits = append(edits, out.sent)
		}
	}
	if len(edits) == 0 {
		return nil
	}
	if replace == nil {
		return errors.New("realtime provider cannot update historical tool outputs")
	}
	return replace(ctx, edits)
}
