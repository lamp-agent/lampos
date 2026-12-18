package engine

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func memorySearchDefinition(name string) providers.ToolDefinition {
	return providers.ToolDefinition{
		Name:        name,
		Description: "Find active facts by topic. Opt into superseded history for prior values. Use at most one time filter. Use evidence for when the user said something (requires source events), valid for when a fact held, or recorded for when memory was saved. Keep relative dates out of the topic. Ask for the user's timezone if unknown.",
		Parameters: json.RawMessage(`{"type":"object","required":["query"],"properties":{
			"query":{"type":"string","minLength":1,"maxLength":512},
			"include_superseded_history":{"type":"boolean"},
			"time_range":{"type":"object","description":"RFC3339 from inclusive to until exclusive, at most 366 days.","required":["axis","from","until"],"properties":{
				"axis":{"type":"string","enum":["valid","recorded","evidence"]},
				"from":{"type":"string"},"until":{"type":"string"}
			},"additionalProperties":false},
			"relative_range":{"type":"object","required":["axis","period","timezone"],"properties":{
				"axis":{"type":"string","enum":["valid","recorded","evidence"]},
				"period":{"type":"string","minLength":1,"maxLength":32,"description":"today, yesterday, this week, last week, or this/last plus a weekday. Weeks start Monday. last Tuesday and 上周二 both mean Tuesday of the previous calendar week."},
				"timezone":{"type":"string","minLength":1,"maxLength":64,"description":"User's explicit IANA time zone such as Asia/Shanghai or America/New_York, or UTC."}
			},"additionalProperties":false}
		},"additionalProperties":false}`),
	}
}

type memoryMatch struct {
	ID           string               `json:"id"`
	Fact         string               `json:"fact"`
	Citation     string               `json:"citation,omitempty"`
	Scope        string               `json:"scope,omitempty"`
	Kind         string               `json:"memory_kind,omitempty"`
	SupersededAt *time.Time           `json:"superseded_at,omitempty"`
	SupersededBy string               `json:"superseded_by_id,omitempty"`
	Retraction   string               `json:"retraction_reason,omitempty"`
	ValidFrom    time.Time            `json:"valid_from,omitzero"`
	ValidTo      *time.Time           `json:"valid_to,omitempty"`
	IngestedAt   *time.Time           `json:"ingested_at,omitempty"`
	Invalidated  *time.Time           `json:"invalidated_at,omitempty"`
	Revision     *uint64              `json:"memory_revision,omitempty"`
	Window       *harness.MemoryRange `json:"time_range,omitempty"`
	Truncated    bool                 `json:"truncated,omitempty"`
}

func (h *DynamicHarness) memoryTool(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall) (json.RawMessage, error) {
	var req struct {
		Query    string               `json:"query"`
		History  bool                 `json:"include_superseded_history"`
		Range    *harness.MemoryRange `json:"time_range,omitempty"`
		Relative *relativeMemoryRange `json:"relative_range,omitempty"`
	}
	if err := parseArgs(c.Arguments, &req); err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Query) == "" || utf8.RuneCountInString(req.Query) > 512 || !req.Range.Valid() {
		return nil, api.ErrInvalid
	}
	if req.Relative != nil {
		if req.Range != nil {
			return nil, api.ErrInvalid
		}
		window, err := req.Relative.resolve(memoryReferenceTime(ctx))
		if err != nil {
			return nil, err
		}
		req.Range = window
	}
	// Sample before reading so a concurrent edit can only expire a result.
	var revision *uint64
	if reader, ok := h.sessionMemory(s).(store.MemoryGenerationReader); ok && canReadMemory(p) {
		allowed, err := h.personalMemoryAllowed(ctx, s)
		if err != nil || !allowed {
			return json.RawMessage("[]"), err
		}
		value, err := reader.MemoryGeneration(ctx, s)
		if err != nil {
			return nil, err
		}
		revision = &value
	}
	memories, err := h.searchMemoryRange(ctx, s, p, req.Query, req.History, req.Range)
	if err != nil {
		return nil, err
	}
	matches := make([]memoryMatch, 0, len(memories))
	for _, m := range memories {
		matches = append(matches, memoryMatch{
			ID: m.ID, Fact: m.Fact, Citation: m.Citation, Scope: m.Scope, Kind: m.Kind, SupersededBy: m.SupersededByID,
			Retraction: m.RetractionReason, ValidFrom: m.ValidFrom, ValidTo: m.ValidTo,
			IngestedAt: m.IngestedAt, Invalidated: m.InvalidatedAt, SupersededAt: m.SupersededAt,
		})
	}
	if len(matches) > 0 {
		matches[0].Revision = revision
		if req.Relative != nil {
			matches[0].Window = req.Range
		}
	}
	return inlineMatches(matches, h.cfg.MaxInlineToolBytes)
}

// A permanent artifact would remain downloadable after the owner deleted
// its source. Pack complete ranked rows; truncate only an oversized top hit.
func inlineMatches(matches []memoryMatch, limit int) (json.RawMessage, error) {
	body := []byte{'['}
	for i, match := range matches {
		raw, err := json.Marshal(match)
		if err != nil {
			return nil, err
		}
		if len(body)+len(raw)+1+min(i, 1) > limit {
			if i > 0 {
				break
			}
			match.Truncated = true
			fact := []rune(match.Fact)
			end := sort.Search(len(fact), func(n int) bool {
				match.Fact = string(fact[:n+1])
				trial, e := json.Marshal(match)
				return e != nil || len(trial)+2 > limit
			})
			if end == 0 {
				return nil, api.ErrInvalid
			}
			match.Fact = string(fact[:end])
			return json.Marshal([]memoryMatch{match})
		}
		if i > 0 {
			body = append(body, ',')
		}
		body = append(body, raw...)
	}
	return append(body, ']'), nil
}

const expiredMemory = `{"status":"EXPIRED","message":"Search memory again for current evidence."}`

// Never replay an old memory response on reconnect or after a concurrent
// edit. Renew once per projection, only when the current turn has a receipt.
func (h *DynamicHarness) refreshMemoryReceipts(ctx context.Context, s harness.Session, p HarnessProfile, in []providers.Message, live bool) []providers.Message {
	reader, versioned := h.sessionMemory(s).(store.MemoryGenerationReader)
	var current uint64
	var checked, authorized, cloned bool
	var calls []providers.ToolCall
	start := len(in) - 1
	for start > 0 && !in[start].StartsUserTurn() {
		start--
	}
	for i := max(start, 0); i < len(in); i++ {
		m := in[i]
		if m.Role == api.Assistant {
			calls = m.ToolCalls
		}
		if m.Role != api.Tool || len(m.Parts) == 0 {
			continue
		}
		index := slices.IndexFunc(calls, func(c providers.ToolCall) bool {
			return c.ID == m.ToolCallID && (c.Name == "search_memory" || c.Name == "memory_search")
		})
		if index < 0 {
			continue
		}
		if !checked {
			checked = true
			ok, err := h.personalMemoryAllowed(ctx, s)
			authorized = !live && err == nil && ok && canReadMemory(p)
			if authorized && versioned {
				current, err = reader.MemoryGeneration(ctx, s)
				authorized = err == nil
			}
		}
		if authorized && p.grants(calls[index].Name) {
			if !versioned {
				continue
			}
			var rows []struct {
				Revision *uint64 `json:"memory_revision"`
			}
			if json.Unmarshal([]byte(m.Parts[0].Text), &rows) == nil && (len(rows) == 0 || rows[0].Revision != nil && *rows[0].Revision == current) {
				continue
			}
		}
		if !cloned {
			in = slices.Clone(in)
			cloned = true
		}
		in[i].Parts = []providers.Part{{Text: expiredMemory}}
	}
	return in
}
