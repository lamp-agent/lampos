package engine

import (
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/compaction"
	"github.com/lamp-agent/lampos/providers"
)

func TestReferenceRetentionUsesOnlyCurrentProjectedReceipts(t *testing.T) {
	for _, task := range []string{"Inspect X-3, X-4 and X-5.", `{"sections":[3,4,5]}`, "Compare “Early Lake”, “Rose Bank” and “Bay Hill”"} {
		checkProjectedReceipts(t, task)
	}
}

func checkProjectedReceipts(t *testing.T, task string) {
	t.Helper()
	var in []providers.Message
	user := func() { in = append(in, providers.Message{Role: api.User, Parts: []providers.Part{{Text: task}}}) }
	receipt := func(name, args, body string) {
		in = append(in, providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{call("reused", name, args)}},
			providers.Message{Role: api.Tool, ToolCallID: "reused", Parts: []providers.Part{{Text: body}}})
	}
	user()
	receipt("inspect", "{}", `{"ref":"X-3","section":3,"name":"Early Lake","text":"prior-turn"}`)
	user()
	receipt("load_skills", `{"skills":[{"skill_name":"expired"}]}`, `[{"skill_name":"expired","ref":"X-4","section":4,"name":"Rose Bank","guidance":"withdrawn"}]`)
	receipt("inspect", "{}", `{"ref":"X-5","section":5,"name":"Bay Hill","text":"eligible"}`)
	for range 32 {
		receipt("inspect", "{}", `{"detail":"`+strings.Repeat("w", 120)+`"}`)
	}
	messages := BuildModelMessages(in, nil, 2, 3)
	for _, allow := range []bool{true, false} {
		p := DefaultPrimaryProfile()
		p.MaxContextTokens = 1200
		p.MaxRecentTurns = 1
		p.ToolNames = []string{"load_skills"}
		if allow {
			p.ToolNames = append(p.ToolNames, "inspect")
		}
		out, err := project(messages, p, nil)
		if err != nil || len(out) < 2 {
			t.Fatal("project", err)
		}
		ledger := compaction.JoinMessageText(out[1])
		if !strings.Contains(ledger, "Working-Memory Checkpoint") || strings.Contains(ledger, "prior-turn") || strings.Contains(ledger, "withdrawn") || strings.Contains(ledger, "eligible") != allow {
			t.Fatalf("unexpected evidence with current tool grant %v: %s", allow, ledger)
		}
	}
}
