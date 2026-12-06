package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

type catalogFixture struct {
	names []string
}

func (f catalogFixture) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	var out []providers.ToolDefinition
	for _, name := range f.names {
		out = append(out, providers.ToolDefinition{Name: name, Description: "Operations " + name, Parameters: json.RawMessage(`{"type":"object","properties":{"secret_schema_needle":{"type":"string"}}}`)})
	}
	return out, nil
}
func (f catalogFixture) Catalog(context.Context, api.Scope) ([]tools.Descriptor, error) {
	return []tools.Descriptor{{Name: "op_0", Summary: "Quick check", AlwaysLoaded: true}, {Name: "op_8", Summary: "Search invoices"}}, nil
}
func (f catalogFixture) Invoke(context.Context, api.Scope, providers.ToolCall) (json.RawMessage, error) {
	return json.RawMessage(`{"ok":true}`), nil
}

func hasDefinition(req providers.ChatRequest, name string) bool {
	return slices.ContainsFunc(req.Tools, func(d providers.ToolDefinition) bool {
		return d.Name == name
	})
}

func TestDiscoveryLeasesAcrossInstancesAndImmutableSystem(t *testing.T) {
	ctx := context.Background()
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "org", UserID: "user"}
	_, session, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := skills.NewMemory(map[string]map[string]string{"guide": {"SKILL.md": "---\nname: guide\ndescription: guidance\ntools: [op_7, forbidden]\n---\nPRIVATE-GUIDANCE-NEEDLE"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for i := range 13 {
		names = append(names, fmt.Sprintf("op_%d", i))
	}
	f := catalogFixture{append(slices.Clone(names), "forbidden")}
	p := DefaultPrimaryProfile()
	p.ToolNames = append(names, "search_tools", "load_skills", "unload_skills")
	p.SkillNames = []string{"guide"}
	var next func(providers.ChatRequest, func(providers.ChatDelta) error) error
	var requests []providers.ChatRequest
	cfg := Config{Store: repo, Primary: p, Tools: f, Skills: registry, LeaseTTLTurns: 2, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
			requests = append(requests, r)
			return next(r, emit)
		}}, nil
	}}
	open := func() *DynamicHarness {
		h, err := NewProfileFixture(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.Close)
		return h
	}
	h := open()
	const sys = "unchanged system instructions"
	if _, err = h.append(ctx, &session, harness.SessionEvent{Role: api.System, Modality: api.SystemEvent, Text: sys}); err != nil {
		t.Fatal(err)
	}
	drive := func(instance *DynamicHarness, s harness.Session, action *providers.ToolCall) []providers.ChatRequest {
		requests = nil
		next = func(_ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
			if len(requests) == 1 && action != nil {
				return batch(emit, *action)
			}
			return finish(emit)
		}
		if err := instance.RunTurn(ctx, s.Owner, s.ID, TurnInput{Text: "continue"}, nil); err != nil {
			t.Fatal(err)
		}
		return requests
	}
	search := call("search", "search_tools", `{"query":"invoices"}`)
	r := drive(h, session, &search)
	if len(r) != 2 || !hasDefinition(r[0], "op_0") || hasDefinition(r[0], "op_8") || !hasDefinition(r[1], "op_8") {
		t.Fatal(r)
	}
	for _, d := range r[0].Tools {
		if d.Name == "search_tools" && (!strings.Contains(d.Description, "op_8: Search invoices") || strings.Contains(d.Description, "secret_schema_needle") || strings.Contains(d.Description, "forbidden")) {
			t.Fatal(d)
		}
	}
	load := call("load", "load_skills", `{"skills":[{"skill_name":"guide"}]}`)
	r = drive(h, session, &load)
	if hasDefinition(r[0], "op_7") || !hasDefinition(r[1], "op_7") || hasDefinition(r[1], "forbidden") || hasDefinition(r[0], "op_8") {
		t.Fatal("incorrect activation or grant widening")
	}
	w, err := repo.Recall(ctx, owner, session.ID)
	if err != nil {
		t.Fatal(err)
	}
	canonical, _ := json.Marshal(w.Events)
	if !strings.Contains(string(canonical), "PRIVATE-GUIDANCE-NEEDLE") {
		t.Fatal("missing canonical skill data")
	}
	h2 := open()
	use := call("use", "op_7", "{}")
	r = drive(h2, session, &use)
	if !hasDefinition(r[0], "op_7") {
		t.Fatal("lease lost on a fresh instance")
	}
	r = drive(h2, session, nil)
	if !hasDefinition(r[0], "op_7") {
		t.Fatal("successful use did not renew lease")
	}
	r = drive(h2, session, nil)
	assertExpired := func(r providers.ChatRequest) {
		if hasDefinition(r, "op_7") {
			t.Fatal("expired tool remained mounted")
		}
		encoded, _ := json.Marshal(r.Messages)
		if strings.Contains(string(encoded), "PRIVATE-GUIDANCE-NEEDLE") || !strings.Contains(string(encoded), "call load_skills to reload") {
			t.Fatal(string(encoded))
		}
		if r.Messages[0].Role != api.System || r.Messages[0].Parts[0].Text != systemInstructions || r.Messages[1].Parts[0].Text != sys {
			t.Fatal("system changed", r.Messages[:2])
		}
	}
	assertExpired(r[0])
	drive(h2, session, &load)
	unload := call("unload", "unload_skills", `{"skills":["guide"]}`)
	r = drive(h2, session, &unload)
	assertExpired(r[1])
	w2, err := repo.Recall(ctx, owner, session.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(w.Events, w2.Events[:len(w.Events)]) {
		t.Fatal("projection modified committed raw events")
	}
	_, other, err := repo.EnsureDot(ctx, api.Scope{TenantID: "other", UserID: "user"})
	if err != nil {
		t.Fatal(err)
	}
	if hasDefinition(drive(h2, other, nil)[0], "op_7") {
		t.Fatal("session lease leaked")
	}
}

func TestBuildModelMessagesPrunesOnlyOlderUserTurns(t *testing.T) {
	in := []providers.Message{{Role: api.System, Parts: []providers.Part{{Text: "fixed"}}}}
	for i := range 5 {
		id := fmt.Sprint(i)
		in = append(in, providers.Message{Role: api.User, Parts: []providers.Part{{Text: "user" + id}}},
			providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{call(id, "lookup", "{}")}},
			providers.Message{Role: api.Tool, ToolCallID: id, Parts: []providers.Part{{Text: `{"status":"OK","artifact_uri":"artifact://fixture","evidence":"full-original"}`}}})
	}
	before, _ := json.Marshal(in)
	out := BuildModelMessages(in, nil, 5, 3)
	for i := range 5 {
		msg := out[3+i*3]
		if msg.ToolCallID != fmt.Sprint(i) || !strings.Contains(msg.Parts[0].Text, "artifact://fixture") || strings.Contains(msg.Parts[0].Text, "full-original") != (i >= 2) {
			t.Fatal(i, msg)
		}
		want := in[2+i*3]
		want.TrustLevel = api.TrustedSystem
		if !reflect.DeepEqual(out[2+i*3], want) {
			t.Fatal("assistant intent changed")
		}
	}
	after, _ := json.Marshal(in)
	if string(before) != string(after) {
		t.Fatal("input mutated")
	}
}

func TestOversizedResultStoredAndReadThroughTools(t *testing.T) {
	raw := json.RawMessage("{\n  \"report\":\"" + strings.Repeat("x", 9000) + "needle\"\n}")
	f := &fixtures{invoke: func(context.Context, providers.ToolCall) (json.RawMessage, error) {
		return raw, nil
	}}
	step := 0
	var ref string
	model := scriptModel{next: func(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		step++
		switch step {
		case 1:
			return batch(emit, call("big", "inspect", "{}"))
		case 2:
			txt := r.Messages[len(r.Messages)-1].Parts[0].Text
			var e artifactEnvelope
			if err := json.Unmarshal([]byte(txt), &e); err != nil || e.URI == "" || e.Bytes != int64(len(raw)) || e.Lines != 3 || e.Head == "" || e.Tail == "" || len(txt) > 8192 {
				t.Fatal(txt, err)
			}
			ref = e.URI
			q, _ := json.Marshal(artifacts.ReadRequest{URI: ref, GrepPattern: "needle", Limit: 16})
			return batch(emit, call("read", "read_artifact", string(q)))
		default:
			var page artifacts.Page
			body := unwrappedIFC(t, ctx, r.Messages[len(r.Messages)-1], "read_artifact")
			if err := json.Unmarshal([]byte(body), &page); err != nil || len(page.Matches) != 1 || !strings.Contains(page.Matches[0].Content, "needle") {
				t.Fatal(page, err)
			}
			return finish(emit)
		}
	}}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"inspect", "read_artifact"}
	a := artifacts.NewMemory()
	h, s := setup(t, Config{Primary: p, Tools: f, Artifacts: a, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}})
	ctx := context.Background()
	if err := h.RunTurn(ctx, s.Owner, s.ID, TurnInput{Text: "read report"}, nil); err != nil {
		t.Fatal(err)
	}
	var restored strings.Builder
	for offset := int64(0); offset < int64(len(raw)); {
		page, err := a.Read(ctx, s.Owner, s.ID, artifacts.ReadRequest{URI: ref, Offset: offset, Limit: 2048})
		if err != nil {
			t.Fatal(err)
		}
		restored.WriteString(page.Content)
		if page.NextOffset <= offset {
			t.Fatal("cursor did not advance")
		}
		offset = page.NextOffset
	}
	if restored.String() != string(raw) {
		t.Fatal("artifact bytes changed")
	}
}
