package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

type datedEvalTurn struct {
	Session string   `json:"session"`
	Date    string   `json:"date"`
	Role    api.Role `json:"role"`
	Content string   `json:"content"`
}

// RunLongMemory imports both sides of each historical conversation. Generating
// fresh replies to the supplied user turns would replace the source evidence.
func (d *NativeEvalDriver) RunLongMemory(ctx context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
	var history eval.DatedHistory
	if err := json.Unmarshal(r.Input, &history); err != nil {
		return eval.EpisodeResult{}, err
	}
	if history.Sessions == nil || strings.TrimSpace(history.Question) == "" || history.QuestionDate == "" {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	ep, err := d.episode(ctx, r)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	err = ep.runLongMemory(ctx, history)
	result, finishErr := ep.Result()
	return result, errors.Join(err, finishErr)
}

func (e *nativeEpisode) runLongMemory(ctx context.Context, in eval.DatedHistory) error {
	window, err := gateway.NewEvalWindow(e.Repository, e.Options.Redis)
	if err != nil {
		return err
	}
	e.Store = window.Cached
	var compact func(context.Context, harness.Session, engine.HarnessProfile) error
	if err := e.Open(ctx, datedEvalChat{}, func(c *engine.Config) {
		gateway.ConfigureEvalCompaction(c, e.Store)
		compact = c.Compact
	}); err != nil {
		return err
	}
	profile, err := e.Harness.ResolveExecutionSpec(ctx, e.Session, e.Overrides)
	if err != nil {
		return err
	}
	head := e.Session.LastSeq
	count := 0
	for _, s := range in.Sessions {
		if s.Date == "" || s.ID == "" || len(s.Messages) == 0 {
			return api.ErrInvalid
		}
		for _, m := range s.Messages {
			if (m.Role != api.User && m.Role != api.Assistant) || strings.TrimSpace(m.Content) == "" {
				return api.ErrInvalid
			}
			source := datedEvalTurn{s.ID, s.Date, m.Role, m.Content}
			raw, err := json.Marshal(source)
			if err != nil {
				return err
			}
			event := harness.SessionEvent{ID: newUUID(), DotID: e.Session.DotID, Owner: e.Owner, SessionID: e.Session.ID, Role: m.Role, Modality: api.Text, Text: string(raw)}
			added, err := e.Store.AppendEvent(ctx, event, head)
			if err != nil {
				return err
			}
			head = added.Seq
			count++
			if err := e.indexNotebook(ctx, source); err != nil {
				return err
			}
		}
		if err := compact(ctx, e.Session, profile); err != nil {
			return err
		}
		current, err := e.Store.Get(ctx, e.Owner, e.Session.ID)
		if err != nil {
			return err
		}
		head = current.LastSeq
	}
	if _, err := e.Store.Recall(ctx, e.Owner, e.Session.ID); err != nil {
		return err
	}
	if err := window.Expire(ctx); err != nil {
		return err
	}
	w, reads, refilled, err := window.Probe(ctx, e.Owner, e.Session.ID, 1)
	if err != nil {
		return err
	}
	var covered uint64
	if w.Summary != nil {
		covered = w.Summary.CoveredThrough
	}
	e.Observe("longmemeval.recall", map[string]any{"source_sessions": len(in.Sessions), "source_messages": count, "window_head": w.Head, "summary_covered_through": covered, "cold_reads": reads, "cache_refilled": refilled, "cache": window.Name})
	// Measure an actual model-initiated tool result. Automatic pre-inference
	// fact projection also reads the store and is not a notebook tool call.
	e.OnToolResult = func(ev engine.Event) {
		if ev.ToolName == "search_memory" {
			var matches []json.RawMessage
			if json.Unmarshal(ev.Result, &matches) == nil && matches != nil {
				e.Observe("longmemeval.memory_search", map[string]any{"matches": len(matches)})
			}
		}
	}
	return e.Turn(ctx, "Question date: "+in.QuestionDate+"\n"+in.Question)
}

func (e *nativeEpisode) indexNotebook(ctx context.Context, turn datedEvalTurn) error {
	// Keep even the worst-case JSON escape expansion below the common SQL
	// memory fact limit. Each chunk retains the original speaker and date.
	content := []rune(turn.Content)
	for len(content) > 0 {
		end := min(8192, len(content))
		turn.Content = string(content[:end])
		raw, err := json.Marshal(turn)
		if err != nil {
			return err
		}
		if err := e.SeedFact(ctx, string(raw)); err != nil {
			return err
		}
		content = content[end:]
	}
	return nil
}

// The offline fixture parses a small notebook grammar. External deployments can
// replace it with their configured chat and compactor providers.
type datedEvalChat struct{}
type notebookEntry struct {
	Date  string
	Topic string
	Value string
}

const notebookPrefix = "Dated notebook summary: "

func notebookRecords(text string) ([]notebookEntry, error) {
	if summary, ok := strings.CutPrefix(text, notebookPrefix); ok {
		var entries []notebookEntry
		err := json.Unmarshal([]byte(summary), &entries)
		return entries, err
	}
	var turn datedEvalTurn
	if err := json.Unmarshal([]byte(text), &turn); err != nil {
		return nil, nil
	}
	data, ok := strings.CutPrefix(turn.Content, "Notes on ")
	if !ok {
		return nil, nil
	}
	subject, value, ok := strings.Cut(data, ": ")
	if !ok {
		return nil, nil
	}
	return []notebookEntry{{turn.Date, subject, value}}, nil
}

func (m datedEvalChat) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	if len(r.Messages) < 2 || len(r.Messages[0].Parts) == 0 || len(r.Messages[len(r.Messages)-1].Parts) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	last := r.Messages[len(r.Messages)-1].Parts[0].Text
	var records []notebookEntry
	collect := func(text string) error {
		next, err := notebookRecords(text)
		records = append(records, next...)
		return err
	}
	var answer string
	if strings.HasPrefix(r.Messages[0].Parts[0].Text, "Summarize the supplied historical conversation") {
		var doc struct {
			Previous string                  `json:"previous_summary"`
			Prefix   []struct{ Text string } `json:"evicted_events"`
		}
		if err := json.Unmarshal([]byte(last), &doc); err != nil {
			return providers.ChatResult{}, err
		}
		if err := collect(doc.Previous); err != nil {
			return providers.ChatResult{}, err
		}
		for _, s := range doc.Prefix {
			if err := collect(s.Text); err != nil {
				return providers.ChatResult{}, err
			}
		}
		b, err := json.Marshal(records)
		if err != nil {
			return providers.ChatResult{}, err
		}
		answer = notebookPrefix + string(b)
	} else {
		var question string
		for _, msg := range r.Messages {
			for _, part := range msg.Parts {
				if msg.Role == api.User && strings.HasPrefix(part.Text, "Question date: ") {
					_, question, _ = strings.Cut(part.Text, "\n")
				}
				if msg.Role == api.Tool {
					var matches []struct{ Fact string }
					if err := json.Unmarshal([]byte(part.Text), &matches); err != nil {
						return providers.ChatResult{}, err
					}
					for _, match := range matches {
						if err := collect(match.Fact); err != nil {
							return providers.ChatResult{}, err
						}
					}
					continue
				}
				if err := collect(part.Text); err != nil {
					return providers.ChatResult{}, err
				}
			}
		}
		topic, operation := notebookQuery(question)
		if r.Messages[len(r.Messages)-1].Role == api.User && topic != "" && slices.ContainsFunc(r.Tools, func(def providers.ToolDefinition) bool { return def.Name == "search_memory" }) {
			raw, err := json.Marshal(map[string]string{"query": topic})
			if err != nil {
				return providers.ChatResult{}, err
			}
			return providers.ChatResult{Message: providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "notebook-recall", Name: "search_memory", Arguments: string(raw)}}}, FinishReason: "tool_calls"}, nil
		}
		answer = answerNotebook(records, topic, operation)
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: answer}}}, FinishReason: "stop"}, nil
}

func notebookQuery(question string) (string, string) {
	for _, p := range []struct{ prefix, suffix, operation string }{
		{"List the records for ", ", in time order.", "list"},
		{"How many days separate the first and last records for ", "?", "days"},
		{"What is my latest record for ", "?", "latest"},
	} {
		topic, ok := strings.CutPrefix(question, p.prefix)
		if ok {
			if key, ok := strings.CutSuffix(topic, p.suffix); ok {
				return key, p.operation
			}
		}
	}
	return "", ""
}

func answerNotebook(entries []notebookEntry, topic, operation string) string {
	var values, dates []string
	seen := make(map[notebookEntry]bool)
	slices.SortStableFunc(entries, func(a, b notebookEntry) int { return strings.Compare(a.Date, b.Date) })
	for _, entry := range entries {
		if entry.Topic == topic && !seen[entry] {
			seen[entry] = true
			values = append(values, entry.Value)
			dates = append(dates, entry.Date)
		}
	}
	if operation == "latest" && len(values) > 0 {
		return values[len(values)-1]
	}
	if operation == "list" && len(values) > 0 {
		return strings.Join(values, ", ")
	}
	if operation == "days" && len(dates) > 1 {
		// The synthetic notebook uses the upstream calendar date format.
		firstDate, _, _ := strings.Cut(dates[0], " ")
		lastDate, _, _ := strings.Cut(dates[len(dates)-1], " ")
		first, err1 := time.Parse("2006/01/02", firstDate)
		last, err2 := time.Parse("2006/01/02", lastDate)
		if err1 == nil && err2 == nil {
			return strconv.Itoa(int(last.Sub(first).Hours() / 24))
		}
	}
	return "Insufficient information."
}

func (m datedEvalChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	res, err := m.Complete(ctx, r)
	if err != nil {
		return fmt.Errorf("notebook fixture: %w", err)
	}
	delta := providers.ChatDelta{ToolCalls: res.Message.ToolCalls, FinishReason: res.FinishReason}
	if len(res.Message.Parts) > 0 {
		delta.Text = res.Message.Parts[0].Text
	}
	return emit(delta)
}
