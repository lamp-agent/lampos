package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestMemoryToolReceiptsExpireAfterForget(t *testing.T) {
	ctx := t.Context()
	h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return nil, nil }})
	db := h.cfg.Store.(*store.Memory)
	h.cfg.Memory = db
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"search_memory"}
	p.MemoryPolicy = registry.GlobalAndAgent
	day := time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)
	fact := harness.Memory{Owner: s.Owner, DotID: s.DotID, Scope: harness.UserGlobal, Fact: "Lunar memory item", ValidFrom: day}
	if _, err := db.PutFactStudio(ctx, fact, 5); err != nil {
		t.Fatal(err)
	}
	fact.ValidFrom = day.Add(time.Hour)
	latest, err := db.PutFactStudio(ctx, fact, 5)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := db.ConsolidateStudio(ctx, s.Owner); n != 1 || err != nil {
		t.Fatalf("consolidated %d: %v", n, err)
	}
	page := 2
	anchor, err := db.CreateMemoryEvidence(ctx, s.Owner, api.CreateMemoryEvidenceRequest{
		MemoryID: latest.ID, Modality: api.EvidenceDocumentPage, ArtifactURI: "artifact://handbook",
		Title: "Handbook", PageNumber: &page, QuoteExcerpt: "Private paragraph", ContentSHA256: strings.Repeat("a", 64),
	})
	if err != nil {
		t.Fatal(err)
	}
	citation := "[source: Handbook#p2 | " + anchor.EvidenceID + "]"
	projection, err := h.relevantMemory(ctx, s, p, []string{"Lunar"})
	if err != nil || len(projection.facts) != 1 || projection.facts[0] != fact.Fact+" "+citation {
		t.Fatalf("missing document citation: %+v, %v", projection, err)
	}
	c := call("recall", "search_memory", `{"query":"Lunar","include_superseded_history":true,"time_range":{"axis":"valid","from":"2025-02-03T12:00:00+08:00","until":"2025-02-03T14:00:00+08:00"}}`)
	raw, err := h.memoryTool(ctx, s, p, c)
	if !strings.Contains(string(raw), citation) || strings.Contains(string(raw), "Private paragraph") {
		t.Fatalf("expected only a concise citation: %s", raw)
	}
	if err != nil || strings.Count(string(raw), "Lunar") != 2 || !strings.Contains(string(raw), "superseded_at") {
		t.Fatalf("missing history: %s (%v)", raw, err)
	}
	in := []providers.Message{
		{Role: api.User, Parts: []providers.Part{{Text: "topic"}}},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{c}},
		{Role: api.Tool, ToolCallID: c.ID, Parts: []providers.Part{{Text: string(raw)}}},
	}
	project := func(messages []providers.Message, want bool) {
		t.Helper()
		result, err := h.modelInput(ctx, s, messages, &viewState{Turn: 1}, p, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range result {
			if m.Role == api.Tool {
				if strings.Contains(m.Parts[0].Text, "Lunar") != want {
					t.Fatalf("stale receipt: %s", m.Parts[0].Text)
				}
				return
			}
		}
		t.Fatal("missing tool response")
	}
	project(in, true)
	project(append(in, providers.Message{Role: api.User, Parts: []providers.Part{{Text: "next"}}}), false)
	if err := db.DeleteFact(ctx, s.Owner, latest.ID); err != nil {
		t.Fatal(err)
	}
	project(in, false)
	if in[2].Parts[0].Text != string(raw) {
		t.Fatal("canonical receipt mutated")
	}
	if current, err := h.memoryTool(ctx, s, p, c); err != nil || string(current) != "[]" {
		t.Fatalf("forgotten history: %s (%v)", current, err)
	}
	c.Arguments = `{"query":"Lunar","time_range":{"axis":"valid","from":"2025-02-04T00:00:00Z","until":"2025-02-03T00:00:00Z"}}`
	if _, err := h.memoryTool(ctx, s, p, c); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted reversed interval: %v", err)
	}
}

func TestMemoryToolSaveRequiresOwnerEvidence(t *testing.T) {
	ctx := t.Context()
	h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return nil, nil }})
	db := h.cfg.Store.(*store.Memory)
	h.cfg.Memory = db
	p := DefaultPrimaryProfile()
	p.MemoryPolicy = registry.GlobalAndAgent
	p.ToolNames = []string{"save_memory"}
	save := func(seq uint64, marker string) error {
		t.Helper()
		origin := harness.SessionEvent{ID: uuid(), SessionID: s.ID, Owner: s.Owner, DotID: s.DotID, Seq: seq,
			Role: api.User, Modality: api.Text, Text: "Please remember that my dog is called Daisy", Tool: json.RawMessage(marker)}
		if err := db.Append(ctx, origin, seq-1); err != nil {
			t.Fatal(err)
		}
		// A recovered checkpoint carries the event identity, not its trust label.
		origin.Tool = nil
		_, err := h.saveMemory(ctx, s, origin, p, call("save", "save_memory", `{"fact":"Daisy is the owner's dog"}`))
		return err
	}
	if err := save(1, ""); err != nil {
		t.Fatal(err)
	}
	if err := save(2, `{"lamp_scheduled":true}`); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("accepted a scheduled message: %v", err)
	}
	rows, err := db.SearchAgent(ctx, s.Owner, s.DotID, s.AgentID, false, "Daisy")
	if err != nil || len(rows) != 1 || rows[0].SourceSessionID != s.ID || rows[0].SourceStart != 1 || rows[0].SourceEnd != 1 {
		t.Fatalf("owner evidence missing: %+v (%v)", rows, err)
	}
}

func TestMemoryOversizedToolOutputStaysRevocable(t *testing.T) {
	first := memoryMatch{ID: "a", Fact: strings.Repeat("编程<", 4096)}
	second := memoryMatch{ID: "b", Fact: "another"}
	body, err := inlineMatches([]memoryMatch{first, second}, 512)
	var rows []memoryMatch
	if err != nil || len(body) > 512 || json.Unmarshal(body, &rows) != nil || len(rows) != 1 || rows[0].ID != "a" ||
		!rows[0].Truncated || rows[0].Fact == "" || !strings.HasPrefix(first.Fact, rows[0].Fact) {
		t.Fatalf("bad bounded memory output: %s (%v)", body, err)
	}
}
