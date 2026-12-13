package openai

import "github.com/lamp-agent/lampos/providers/internal/model"

type responseSummary struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// Only keep encrypted reasoning items, their provider-authored summaries
// and positions. In particular, never retain reasoning_text, raw outputs,
// customer messages or runnable function arguments in this recipe.
type replayItem struct {
	Type      string            `json:"type"`
	ID        string            `json:"id,omitempty"`
	Encrypted string            `json:"encrypted_content,omitempty"`
	Summary   []responseSummary `json:"summary,omitempty"`
	Size      int               `json:"size,omitempty"`
}

// Some proxies omit the final output array after streaming every item. Use
// only a complete, bounded index sequence. The terminal array always wins.
func (s *responsesStream) rememberCompleted(e responsesEvent, size int) {
	if s.incompleteLayout {
		return
	}
	s.completedBytes += size
	if s.completedBytes > model.MaxContinuationBytes || e.OutputIndex < 0 || e.OutputIndex >= 1024 ||
		s.completed[e.OutputIndex].Type != "" || (e.Item.Type != "reasoning" && e.Item.Type != "message") {
		s.completed = nil
		s.incompleteLayout = true
		return
	}
	if s.completed == nil {
		s.completed = make(map[int]responsesOutput)
	}
	if e.Item.Type == "reasoning" {
		e.Item.Content = nil
	}
	s.completed[e.OutputIndex] = e.Item
}

func (s *responsesStream) mergeCompleted(calls []responsesOutput) []responsesOutput {
	if len(s.completed) == 0 || len(calls) == 0 {
		return nil
	}
	out := make([]responsesOutput, len(s.completed)+len(calls))
	index := 0
	for i := range out {
		if item, ok := s.completed[i]; ok {
			out[i] = item
		} else if index < len(calls) && s.order[index] == i {
			out[i] = calls[index]
			index++
		} else {
			return nil
		}
	}
	return out
}

func (r responsesReply) continuation(req model.ChatRequest, text string, calls []model.ToolCall, summaries bool) *model.Continuation {
	if len(calls) == 0 || len(r.Output) > 1024 {
		return nil
	}
	var recipe []replayItem
	hasState := false
	var size int
	for _, item := range r.Output {
		size += len(item.Encrypted) + len(item.ID)
		if size > model.MaxContinuationBytes {
			return nil
		}
		entry := replayItem{Type: item.Type}
		switch item.Type {
		case "reasoning":
			if item.Encrypted == "" {
				return nil
			}
			entry.ID, entry.Encrypted = item.ID, item.Encrypted
			for _, summary := range item.Summary {
				if summaries && summary.Type == "summary_text" {
					size += len(summary.Text) + len(summary.Type)
					if size > model.MaxContinuationBytes {
						return nil
					}
					entry.Summary = append(entry.Summary, summary)
				}
			}
			hasState = true
		case "message":
			for _, part := range item.Content {
				if part.Type != "output_text" {
					return nil
				}
				entry.Size += len(part.Text)
			}
		case "function_call":
			entry.ID = item.ID
		default:
			return nil
		}
		recipe = append(recipe, entry)
	}
	if !hasState {
		return nil
	}
	return req.CaptureContinuation(text, calls, recipe)
}

func replayResponse(req model.ChatRequest, m model.Message) []map[string]any {
	var recipe []replayItem
	text, ok := req.RestoreContinuation(m, &recipe)
	if !ok {
		return nil
	}
	var input []map[string]any
	calls := m.ToolCalls
	var encrypted bool
	for _, item := range recipe {
		entry := map[string]any{"type": item.Type}
		switch item.Type {
		case "reasoning":
			if item.Encrypted == "" {
				return nil
			}
			if item.Summary == nil {
				item.Summary = []responseSummary{}
			}
			entry["encrypted_content"], entry["summary"] = item.Encrypted, item.Summary
			encrypted = true
		case "message":
			if item.Size < 0 || item.Size > len(text) {
				return nil
			}
			entry["role"], entry["content"] = "assistant", text[:item.Size]
			text = text[item.Size:]
		case "function_call":
			if len(calls) == 0 {
				return nil
			}
			c := calls[0]
			calls = calls[1:]
			entry["call_id"], entry["name"], entry["arguments"] = c.ID, c.Name, c.Arguments
		default:
			return nil
		}
		if item.ID != "" {
			entry["id"] = item.ID
		}
		input = append(input, entry)
	}
	if !encrypted || len(calls) != 0 || text != "" {
		return nil
	}
	model.RecordReplay(req)
	return input
}
