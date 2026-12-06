package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestActiveGuidanceRecalledAfterCanonicalCompaction(t *testing.T) {
	ctx := context.Background()
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "org", UserID: "user"}
	_, s, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := skills.NewMemory(map[string]map[string]string{"guide": {"SKILL.md": "---\nname: guide\ndescription: guide\n---\nAn exact leased instruction."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var last providers.ChatRequest
	step := 0
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		step++
		last = r
		if step == 1 {
			return batch(emit, call("docs", "load_skills", `{"skills":[{"skill_name":"guide"}]}`))
		}
		return finish(emit)
	}}
	p := DefaultPrimaryProfile()
	p.MaxRecentTurns = 1
	p.ToolNames = []string{"load_skills"}
	p.SkillNames = []string{"guide"}
	cfg := Config{Store: repo, Primary: p, Skills: reg, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}}
	h, err := NewProfileFixture(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	for _, q := range []string{"load", "continue"} {
		if err := h.RunTurn(ctx, owner, s.ID, TurnInput{Text: q}, nil); err != nil {
			t.Fatal(err)
		}
	}
	w, err := repo.Recall(ctx, owner, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	cut := w.Events[len(w.Events)-3].Seq
	s, err = repo.Get(ctx, owner, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = repo.AppendEvent(ctx, harness.SessionEvent{Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, ID: uuid(), Modality: api.Summary, Role: api.System, Text: "Old turn summarized.", CoveredThrough: cut}, s.LastSeq)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := NewProfileFixture(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	if err := h2.RunTurn(ctx, owner, s.ID, TurnInput{Text: "continue again"}, nil); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(last.Messages)
	if !strings.Contains(string(b), "An exact leased instruction.") || !strings.Contains(string(b), "lamp_lease_") {
		t.Fatal(string(b))
	}
	fresh, err := repo.Recall(ctx, owner, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(fresh)
	if strings.Contains(string(raw), "lamp_lease_") {
		t.Fatal("model projection was written as a canonical event")
	}
}
