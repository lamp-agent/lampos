package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestHarvestArchivedSessionExportsOnlyObservedContext(t *testing.T) {
	ctx := context.Background()
	o := api.Scope{TenantID: "capture-tenant", UserID: newUUID()}
	repo := store.NewMemory()
	dot, _, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	task, err := harness.Manual(dot, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := repo.Put(ctx, harness.Memory{ID: newUUID(), Owner: o, DotID: dot.ID, Scope: harness.UserGlobal, Fact: "unrelated dot secret"}); err != nil {
		t.Fatal(err)
	}
	var seq uint64
	add := func(role api.Role, modality api.Modality, text, payload string) {
		t.Helper()
		e := harness.SessionEvent{ID: newUUID(), Owner: o, SessionID: task.ID, DotID: dot.ID, Role: role, Modality: modality, Text: text, Tool: json.RawMessage(payload)}
		if err := repo.Append(ctx, e, seq); err != nil {
			t.Fatal(err)
		}
		seq++
	}
	add(api.User, api.Text, "prior question", "")
	add(api.Assistant, api.Text, "prior reply", "")
	add(api.User, api.Text, "target prompt", `{"lamp_projection":{"Mounted":{"memory_lookup":true},"Leases":{"travel":{"secret":"raw lease value"}}}}`)
	add(api.Assistant, api.ToolUse, "", `{"ToolCalls":[{"ID":"a","Name":"search_memory","Arguments":"sensitive query"},{"ID":"b","Name":"unrelated_tool","Arguments":"sensitive input"}]}`)
	add(api.Tool, api.ToolUse, "", `{"ToolCallID":"b","Parts":[{"Text":"[{\"fact\":\"arbitrary tool data\"}]"}]}`)
	add(api.Tool, api.ToolUse, "", `{"ToolCallID":"a","Parts":[{"Text":"[{\"id\":\"private-id\",\"fact\":\"preexisting memory for owner-label\"}]"}],"lamp_activity":{"loaded":["atlas"]}}`)
	add(api.Assistant, api.Text, "target oracle", "")
	add(api.User, api.Text, "unfinished trailing turn", "")
	if err := repo.ArchiveTask(ctx, o, task.ID); err != nil {
		t.Fatal(err)
	}
	s := service{repo: repo, runs: repo, workbenchHistory: repo, evalRedactions: []*regexp.Regexp{regexp.MustCompile("owner-label")}}
	c, err := s.harvestEvalSession(ctx, o, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(c.Expected), "target oracle") {
		t.Fatal(string(c.Expected))
	}
	for _, name := range []string{"target prompt", "prior question", "prior reply", "preexisting memory for [redacted]", "memory_lookup", "travel", "atlas", "search_memory", "unrelated_tool"} {
		if !strings.Contains(string(c.Input), name) {
			t.Errorf("missing evidence %s: %s", name, c.Input)
		}
	}
	for _, name := range []string{"target oracle", "owner-label", "arbitrary tool data", "unrelated dot secret", "sensitive", "private-id", "raw lease value", "unfinished trailing turn"} {
		if strings.Contains(string(c.Input), name) {
			t.Errorf("unexpected evidence: %s", name)
		}
	}
	if _, err = s.harvestEvalSession(ctx, api.Scope{TenantID: "foreign", UserID: o.UserID}, task.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestHarvestPairsInterleavedCalls(t *testing.T) {
	ctx := context.Background()
	o := api.Scope{TenantID: "capture", UserID: newUUID()}
	repo := store.NewMemory()
	_, s, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	events := []harness.SessionEvent{
		{Role: api.User, Modality: api.AudioCall, Text: "first call question", Call: &harness.CallTurn{CallID: "one", TurnID: "1"}},
		{Role: api.User, Modality: api.AudioCall, Text: "unanswered other question", Call: &harness.CallTurn{CallID: "two", TurnID: "1"}},
		{Role: api.Assistant, Modality: api.AudioCall, Text: "first call answer", Call: &harness.CallTurn{CallID: "one", TurnID: "2"}},
	}
	for i, e := range events {
		e.ID, e.DotID, e.SessionID, e.Owner = newUUID(), s.DotID, s.ID, o
		if err := repo.Append(ctx, e, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	c, err := (&service{repo: repo, runs: repo, workbenchHistory: repo}).harvestEvalSession(ctx, o, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(c.Input), "first call question") || strings.Contains(string(c.Input), "unanswered") || !strings.Contains(string(c.Expected), "first call answer") {
		t.Fatalf("%s %s", c.Input, c.Expected)
	}
}
