package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/providers"
)

func TestGuidanceRemainsOnTurnFourAndExpiresOnTurnSeven(t *testing.T) {
	in := []providers.Message{
		{Role: api.System, Parts: []providers.Part{{Text: "constant"}}},
		{Role: api.User, Parts: []providers.Part{{Text: "first"}}},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{call("docs", "load_skills", `{"skills":[{"skill_name":"keep"},{"skill_name":"drop"}]}`)}},
		{Role: api.Tool, ToolCallID: "docs", Parts: []providers.Part{{Text: `[{"skill_name":"keep","guidance":"kept-body"},{"skill_name":"drop","guidance":"expired-body"}]`}}},
	}
	v := newView()
	v.nextTurn()
	v.apply("docs", activity{Loaded: []string{"keep", "drop"}}, 6)
	v.apply("unload", activity{Unloaded: []string{"drop"}}, 6)
	for i := 2; i <= 7; i++ {
		v.nextTurn()
		in = append(in, providers.Message{Role: api.User, Parts: []providers.Part{{Text: "next"}}})
		out := BuildModelMessages(in, v.Leases, i, 3)
		text := out[3].Parts[0].Text
		if strings.Contains(text, "expired-body") || strings.Contains(text, "kept-body") != (i < 7) || !strings.Contains(text, unloadMarker("drop")) || (i == 7 && !strings.Contains(text, unloadMarker("keep"))) {
			t.Fatalf("turn %d: %s", i, text)
		}
		if out[0].Parts[0].Text != "constant" {
			t.Fatal("system prompt changed")
		}
	}
}

func TestSelectiveUnloadOfLargeSkillBatch(t *testing.T) {
	h, s := setup(t, Config{Artifacts: artifacts.NewMemory(), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		}})
	raw, _ := json.Marshal([]map[string]string{
		{"skill_name": "keep", "guidance": strings.Repeat("active", 1800)},
		{"skill_name": "drop", "guidance": strings.Repeat("expired", 1600)},
	})
	short, err := h.inline(context.Background(), s, "load_skills", raw)
	if err != nil {
		t.Fatal(err)
	}
	c := call("a", "load_skills", `{"skills":[{"skill_name":"keep"},{"skill_name":"drop"}]}`)
	v := newView()
	v.nextTurn()
	v.apply(c.ID, activity{Loaded: []string{"keep"}}, 6)
	var envelope artifactEnvelope
	if err := json.Unmarshal(short, &envelope); err != nil || len(envelope.SkillArtifacts) != 2 {
		t.Fatal(string(short), err)
	}
	text := projectGuidance(c, string(short), v.Leases, 1)
	if !strings.Contains(text, envelope.SkillArtifacts["keep"]) || strings.Contains(text, envelope.URI) || strings.Contains(text, envelope.SkillArtifacts["drop"]) || !strings.Contains(text, unloadMarker("drop")) {
		t.Fatal(text)
	}
	page, err := h.cfg.Artifacts.Read(context.Background(), s.Owner, s.ID, artifacts.ReadRequest{URI: envelope.SkillArtifacts["keep"], Limit: 2048})
	if err != nil || !strings.Contains(page.Content, "active") || strings.Contains(page.Content, "expired") {
		t.Fatal(page, err)
	}
}
