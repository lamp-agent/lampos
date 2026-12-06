package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

// A lease can outlive the configured recent-turn window or a durable SQL
// compaction. Detect missing source results by both logical turn and call ID.
func missingGuidance(messages []providers.Message, leases map[string]SkillLease, headTurn int, rehydrated map[uint64]bool) []uint64 {
	visible := make(map[uint64]bool)
	turn := headTurn
	for i := len(messages) - 1; i >= 0; i-- {
		m := messages[i]
		if m.StartsUserTurn() {
			turn--
			continue
		}
		if m.Role != api.Assistant {
			continue
		}
		for _, c := range m.ToolCalls {
			if c.Name != "load_skills" {
				continue
			}
			for _, name := range loadNames(c) {
				l, ok := leases[name]
				if ok && l.LoadedAtTurn == turn && l.LoadCallID == c.ID {
					visible[l.SourceSeq] = true
				}
			}
		}
	}
	var seqs []uint64
	for _, l := range leases {
		if l.SourceSeq > 0 && !visible[l.SourceSeq] && !rehydrated[l.SourceSeq] {
			seqs = append(seqs, l.SourceSeq)
			visible[l.SourceSeq] = true
		}
	}
	slices.Sort(seqs)
	return seqs
}

func (h *DynamicHarness) recoverGuidance(ctx context.Context, s harness.Session, seq uint64, leases map[string]SkillLease, sources seedObservations) ([]providers.Message, error) {
	source, ok := h.cfg.Store.(interface {
		History(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, error)
	})
	if !ok {
		return nil, fmt.Errorf("canonical history is required to restore active skill guidance")
	}
	rows, err := source.History(ctx, s.Owner, s.ID, seq-1, 1)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || rows[0].Seq != seq || rows[0].Role != api.Tool || rows[0].Modality != api.ToolUse || rows[0].Owner != s.Owner || rows[0].SessionID != s.ID {
		return nil, fmt.Errorf("%w: missing skill source event", api.ErrConflict)
	}
	event := rows[0]
	var saved eventPayload
	if err := json.Unmarshal(event.Tool, &saved); err != nil {
		return nil, err
	}
	if saved.Version != 1 || len(saved.Parts) == 0 {
		return nil, fmt.Errorf("%w: invalid skill source result", api.ErrInvalid)
	}
	var active []string
	turn := 0
	for name, l := range leases {
		if l.SourceSeq == seq && l.LoadCallID == saved.ToolCallID {
			active = append(active, name)
			turn = l.LoadedAtTurn
		}
	}
	if len(active) == 0 {
		return nil, api.ErrForbidden
	}
	slices.Sort(active)
	names := saved.Activity.Loaded
	if len(names) == 0 {
		return nil, fmt.Errorf("%w: missing canonical skill load receipt", api.ErrInvalid)
	}
	for _, name := range active {
		if !slices.Contains(names, name) {
			return nil, fmt.Errorf("%w: skill lease missing from load receipt", api.ErrInvalid)
		}
	}
	makeArgs := func(names []string) string {
		selected := make([]map[string]string, 0, len(names))
		for _, name := range names {
			selected = append(selected, map[string]string{"skill_name": name})
		}
		b, _ := json.Marshal(map[string]any{"skills": selected})
		return string(b)
	}
	intent := providers.ToolCall{ID: saved.ToolCallID, Name: "load_skills", Arguments: makeArgs(names)}
	raw := saved.Parts[0].Text
	if sources != nil && len(raw) > h.cfg.MaxInlineToolBytes && h.cfg.Artifacts != nil {
		// Bound inline receipts before filtering. Later lease edits
		// can use the same bounded source and its individual skill URIs.
		bounded, err := h.inline(ctx, s, "load_skills", json.RawMessage(raw))
		if err != nil {
			return nil, err
		}
		raw = string(bounded)
	}
	body := projectGuidance(intent, raw, leases, turn)
	if len(body) > h.cfg.MaxInlineToolBytes {
		bounded, err := h.inline(ctx, s, "load_skills", json.RawMessage(body))
		if err != nil {
			return nil, err
		}
		body = string(bounded)
	}
	// The synthetic ID cannot collide with the original call when the window
	// expands again. The original SQL event is left unchanged.
	observation := toolObservation{call: intent, turn: turn, text: raw}
	intent.ID = "lamp_lease_" + event.ID
	intent.Arguments = makeArgs(active)
	result := []providers.Message{
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{intent}},
		{Role: api.Tool, ToolCallID: intent.ID, Parts: []providers.Part{{Text: body}}},
	}
	sources.remember(result[1], observation)
	return result, nil
}
