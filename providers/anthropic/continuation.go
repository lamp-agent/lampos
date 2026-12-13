package anthropic

import (
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

// A recipe records the block layout, not a second copy of the message.
// Reuse visible text and tool calls exclusively from authenticated history.
type turnBlock struct {
	Kind      string `json:"kind"`
	Length    int    `json:"length,omitempty"`
	Signature string `json:"signature,omitempty"`
	Summary   string `json:"summary,omitempty"`
	Data      string `json:"data,omitempty"`
}

type recordedBlock struct {
	turnBlock
	signature, summary strings.Builder
}

type turnRecorder struct {
	allowSummary bool
	blocks       []*recordedBlock
	visible      strings.Builder
	bytes        int
	discarded    bool
}

func newRecorder(mode *thinking) *turnRecorder {
	if mode == nil {
		return nil
	}
	return &turnRecorder{allowSummary: mode.Display == "summarized"}
}

func (r *turnRecorder) start(b block) {
	if r == nil || r.discarded {
		return
	}
	if len(r.blocks) >= maxContentIndex {
		r.discarded = true
		return
	}
	index := len(r.blocks)
	entry := &recordedBlock{turnBlock: turnBlock{Kind: b.Type}}
	r.blocks = append(r.blocks, entry)
	switch b.Type {
	case "thinking":
		if b.Thinking != nil {
			r.append(index, wireDelta{Type: "thinking_delta", Thinking: *b.Thinking})
		}
		r.append(index, wireDelta{Type: "signature_delta", Signature: b.Signature})
	case "redacted_thinking":
		r.bytes += len(b.Data)
		if b.Data == "" || r.bytes > model.MaxContinuationBytes {
			r.discarded = true
			return
		}
		entry.Data = b.Data
	case "text":
		r.append(index, wireDelta{Type: "text_delta", Text: b.Text})
	case "tool_use":
	default:
		r.discarded = true
	}
}

func (r *turnRecorder) append(index int, d wireDelta) {
	if r == nil || r.discarded {
		return
	}
	r.bytes += len(d.Thinking) + len(d.Signature) + len(d.Text)
	if r.bytes > model.MaxContinuationBytes || !r.allowSummary && d.Thinking != "" {
		r.discarded = true
		return
	}
	entry := r.blocks[index]
	switch d.Type {
	case "text_delta":
		entry.Length += len(d.Text)
		r.visible.WriteString(d.Text)
	case "signature_delta":
		entry.signature.WriteString(d.Signature)
	case "thinking_delta":
		entry.summary.WriteString(d.Thinking)
	}
}

func (r *turnRecorder) capture(q model.ChatRequest, calls []model.ToolCall) *model.Continuation {
	if r == nil || r.discarded {
		return nil
	}
	var signed bool
	recipe := make([]turnBlock, len(r.blocks))
	for i, entry := range r.blocks {
		b := entry.turnBlock
		switch b.Kind {
		case "thinking":
			b.Signature, b.Summary = entry.signature.String(), entry.summary.String()
			if b.Signature == "" {
				return nil
			}
			signed = true
		case "redacted_thinking":
			signed = true
		}
		recipe[i] = b
	}
	if !signed {
		return nil
	}
	return q.CaptureContinuation(r.visible.String(), calls, recipe)
}

func restoreBlocks(q model.ChatRequest, m model.Message, fallback []block) []block {
	var recipe []turnBlock
	text, ok := q.RestoreContinuation(m, &recipe)
	if !ok {
		return fallback
	}
	tools := fallback[len(fallback)-len(m.ToolCalls):]
	out := make([]block, 0, len(recipe))
	var signed bool
	for _, entry := range recipe {
		b := block{Type: entry.Kind}
		switch entry.Kind {
		case "thinking":
			if entry.Signature == "" {
				return fallback
			}
			b.Signature, b.Thinking = entry.Signature, &entry.Summary
			signed = true
		case "redacted_thinking":
			if entry.Data == "" {
				return fallback
			}
			b.Data = entry.Data
			signed = true
		case "text":
			if entry.Length < 0 || entry.Length > len(text) {
				return fallback
			}
			b.Text, text = text[:entry.Length], text[entry.Length:]
		case "tool_use":
			if len(tools) == 0 {
				return fallback
			}
			b, tools = tools[0], tools[1:]
		default:
			return fallback
		}
		out = append(out, b)
	}
	if !signed || len(tools) != 0 || text != "" {
		return fallback
	}
	model.RecordReplay(q)
	return out
}

func (b requestBody) canContinue() bool {
	if len(b.Messages) < 2 {
		return false
	}
	last := b.Messages[len(b.Messages)-2]
	if last.Role != api.Assistant || len(last.Content) == 0 {
		return false
	}
	first := last.Content[0]
	return first.Type == "thinking" || first.Type == "redacted_thinking"
}
