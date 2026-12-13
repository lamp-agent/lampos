package gemini

import (
	"strings"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

const migratedSignature = "skip_thought_signature_validator"

func nativeSignature(s string) bool { return s != "" && s != migratedSignature }

// A thoughtSignature belongs to one exact part. Keep the original boundaries
// even for an empty signed text fragment or parallel unsigned function calls.
type partPosition struct {
	Call      bool    `json:"call,omitempty"`
	Length    int     `json:"length,omitempty"`
	Signature string  `json:"signature,omitempty"`
	Summary   *string `json:"summary,omitempty"`
}

type partRecorder struct {
	parts             []partPosition
	visible           strings.Builder
	bytes             int
	signed, discarded bool
	summaries         bool
}

func (r *partRecorder) record(p outputPart) {
	if r.discarded || p.Thought && p.Signature == "" {
		return
	}
	r.bytes += len(p.Signature) + len(p.Text)
	if r.bytes > model.MaxContinuationBytes || len(r.parts) >= 4096 || p.Thought && !r.summaries || (p.Thought || p.Text != "") && p.FunctionCall != nil {
		// Never retain unsolicited thought text or attach its signature to a
		// neighbouring public part.
		r.discarded = true
		return
	}
	r.signed = r.signed || nativeSignature(p.Signature)
	if p.Thought {
		r.parts = append(r.parts, partPosition{Summary: &p.Text, Signature: p.Signature})
		return
	}
	r.visible.WriteString(p.Text)
	r.parts = append(r.parts, partPosition{Call: p.FunctionCall != nil, Length: len(p.Text), Signature: p.Signature})
}

func (r *partRecorder) capture(req model.ChatRequest, calls []model.ToolCall) *model.Continuation {
	if !r.signed || r.discarded {
		return nil
	}
	return req.CaptureContinuation(r.visible.String(), calls, r.parts)
}

func restoreParts(req model.ChatRequest, m model.Message, fallback []part) []part {
	var layout []partPosition
	text, ok := req.RestoreContinuation(m, &layout)
	if !ok {
		return fallback
	}
	tools := fallback[len(m.Parts):]
	parts := make([]part, 0, len(layout))
	var signed bool
	for _, entry := range layout {
		p := part{ThoughtSignature: entry.Signature}
		signed = signed || nativeSignature(entry.Signature)
		if entry.Summary != nil {
			p.Thought, p.Text = true, entry.Summary
		} else if entry.Call {
			if len(tools) == 0 {
				return fallback
			}
			p.FunctionCall, tools = tools[0].FunctionCall, tools[1:]
		} else {
			if entry.Length < 0 || entry.Length > len(text) {
				return fallback
			}
			value := text[:entry.Length]
			text = text[entry.Length:]
			p.Text = &value
		}
		parts = append(parts, p)
	}
	if !signed || text != "" || len(tools) != 0 {
		return fallback
	}
	model.RecordReplay(req)
	return parts
}
