package agenteval

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

const EvalReferencePrefix = "Reference: "
const EvalHandoffPrefix = "Call handoff: "

// This extractive fixture can only answer from messages that reached the model.
// No grading oracle, seed value or canonical storage handle is available to it.
type contextEvalChat struct{ scenario, question string }

func ContextEvalChat(scenario, question string) providers.ChatProvider {
	return contextEvalChat{scenario: scenario, question: question}
}
func EvalReference(messages []providers.Message) string {
	return markedText(messages, EvalReferencePrefix)
}

func markedText(messages []providers.Message, prefix string) string {
	for i := len(messages) - 1; i >= 0; i-- {
		for _, part := range messages[i].Parts {
			if value, ok := strings.CutPrefix(part.Text, prefix); ok {
				return value
			}
		}
	}
	return ""
}

func (m contextEvalChat) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	if len(r.Messages) == 0 || len(r.Messages[len(r.Messages)-1].Parts) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	last := r.Messages[len(r.Messages)-1].Parts[0].Text
	answer := "Recorded."
	if len(r.Messages[0].Parts) > 0 && strings.HasPrefix(r.Messages[0].Parts[0].Text, "Summarize the supplied historical conversation") {
		var doc struct {
			Previous string `json:"previous_summary"`
			Prefix   []struct {
				Role api.Role
				Text string
			} `json:"evicted_events"`
		}
		if err := json.Unmarshal([]byte(last), &doc); err != nil {
			return providers.ChatResult{}, err
		}
		answer = doc.Previous
		for _, rec := range doc.Prefix {
			if rec.Role == api.User && strings.HasPrefix(rec.Text, EvalReferencePrefix) {
				answer = rec.Text
			}
		}
		if answer == "" {
			answer = "Earlier entries were recorded."
		}
	} else if last == m.question {
		prior := r.Messages[:len(r.Messages)-1]
		switch m.scenario {
		case "compact_recall", "cold_recall":
			answer = markedText(prior, EvalReferencePrefix)
		case "call_barge":
			answer = ""
			for _, msg := range prior {
				if msg.Role == api.Assistant {
					for _, part := range msg.Parts {
						if strings.HasSuffix(part.Text, "[interrupted]") {
							answer = part.Text
						}
					}
				}
			}
		default:
			answer = markedText(prior, EvalHandoffPrefix)
		}
		if answer == "" {
			answer = "unavailable"
		}
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: answer}}}, FinishReason: "stop"}, nil
}

func (m contextEvalChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	reply, err := m.Complete(ctx, r)
	if err != nil {
		return err
	}
	return emit(providers.ChatDelta{Text: reply.Message.Parts[0].Text, FinishReason: reply.FinishReason})
}

func (e *EvalTrial[P]) runColdContext(ctx context.Context, model contextEvalChat, in TrialInput) error {
	rounds := in.Rounds
	if rounds < 11 || rounds > 64 {
		return fmt.Errorf("%w: compaction episode requires 11 to 64 turns", api.ErrInvalid)
	}
	window, err := NewEvalWindow(e.Repository, e.Options.Redis)
	if err != nil {
		return err
	}
	e.Store = window.Cached
	if err := e.Open(ctx, model, func(c *engine.Config) {
		ConfigureEvalCompaction(c, window.Cached)
	}); err != nil {
		return err
	}
	if err := e.Turn(ctx, EvalReferencePrefix+in.Fact); err != nil {
		return err
	}
	for i := 1; i < rounds; i++ {
		if err := e.Turn(ctx, fmt.Sprintf("Log entry %d is complete.", i)); err != nil {
			return err
		}
	}
	warm, err := window.Cached.Recall(ctx, e.Owner, e.Session.ID)
	if err != nil {
		return err
	}
	if err := window.Expire(ctx); err != nil {
		return err
	}
	readers := 1
	if model.scenario == "cold_recall" {
		readers = 8
	}
	w, reads, refilled, err := window.Probe(ctx, e.Owner, e.Session.ID, readers)
	if err != nil {
		return err
	}
	sourceEvicted := true
	for _, event := range w.Events {
		if event.Role == api.User && event.Text == EvalReferencePrefix+in.Fact {
			sourceEvicted = false
		}
	}
	summary := w.Summary != nil && w.Summary.CoveredThrough > 0 && w.Head == warm.Head
	if err := e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	e.Output = map[string]any{"answer": e.Answer, "summary_present": summary, "source_evicted": sourceEvicted, "cold_reads": reads, "cache_refilled": refilled}
	var covered uint64
	if w.Summary != nil {
		covered = w.Summary.CoveredThrough
	}
	e.Observe("context.cold_recall", map[string]any{"store": e.Options.Storage, "cache": window.Name, "readers": readers, "cold_reads": reads, "summary_covered_through": covered, "warm_head": warm.Head, "restored_head": w.Head, "cache_refilled": refilled})
	return nil
}

func ConfigureEvalCompaction(c *engine.Config, repo store.Repository) {
	chat := c.Chat
	c.Compact = func(ctx context.Context, session harness.Session, p engine.HarnessProfile) error {
		summary, err := chat(ctx, providers.Compactor)
		if err != nil {
			return err
		}
		return store.Compact(ctx, repo, session, p.WindowPolicy(), summary)
	}
}
