package mutator

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/providers"
)

func patchFor(t *testing.T, q evo.SynthesisRequest, raw string) evo.Proposal {
	t.Helper()
	var b blueprint
	if err := json.Unmarshal(q.Baseline, &b); err != nil {
		t.Fatal(err)
	}
	p, err := (Service{}).materialize(t.Context(), q, b, []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func legacyGuidance(t *testing.T) evo.SynthesisRequest {
	t.Helper()
	q := seed(t)
	q.Policy.MaxPromptGrowthPct = 60
	q.Baseline = []byte(strings.Replace(string(q.Baseline), "Format a note", `Format a note\n\n<rsi>\nOriginal example.\n</rsi>`, 1))
	p := patchFor(t, q, `{"prompt_append":"Consult examples. Consult examples.","tool_guidance":{"format":"Compare records before formatting. Compare records."}}`)
	if p.Rejection != "" || ValidateProposal(q.Baseline, q.Policy, p) != nil {
		t.Fatal("legacy candidate no longer reproducible", p.Rejection)
	}
	q.Baseline = p.Blueprint
	q.Generated = evo.GeneratedGuidance{
		AppendedPrompt: "Consult examples. Consult examples.",
		Tools:          map[string]string{"format": "Compare records before formatting. Compare records."},
	}
	return q
}

func TestReplacePromotedGuidanceOnly(t *testing.T) {
	q := legacyGuidance(t)
	a := &actor{reply: `{"diagnosis":"Shorten repeated advice.","proposals":[{"prompt_guidance":"Check examples.","tool_guidance_sections":{"format":"Compare records."}},{"tool_guidance_sections":{"format":""},"prompt_guidance":""}]}`}
	svc := Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { return a, nil }}
	got, err := svc.Synthesize(t.Context(), q)
	if err != nil || len(got.Proposals) != 2 {
		t.Fatal(err)
	}
	payload := a.request.Messages[1].Parts[0].Text
	for _, private := range []string{"Original example.", "Format a note", "PRIVATE_HEADER", "service.private"} {
		if strings.Contains(payload, private) {
			t.Fatalf("owner field %q in synthesis", private)
		}
	}
	if !strings.Contains(payload, `"editable_tool_guidance":{"format":"Compare records before formatting. Compare records."}`) ||
		!strings.Contains(payload, `"editable_guidance":"Consult examples. Consult examples."`) || strings.Count(payload, "Consult examples.") != 2 {
		t.Fatal("missing or duplicated prior advice")
	}
	for i, p := range got.Proposals {
		if p.Rejection != "" || ValidateProposalWithGuidance(q.Baseline, q.Policy, q.Generated, p) != nil {
			t.Fatalf("rejected edit %d: %s", i, p.Rejection)
		}
		if ValidateProposal(q.Baseline, q.Policy, p) == nil {
			t.Fatal("rewrite without provenance")
		}
		bad := p
		bad.Blueprint = []byte(strings.Replace(string(p.Blueprint), "Original example.", "Replaced example.", 1))
		if ValidateProposalWithGuidance(q.Baseline, q.Policy, q.Generated, bad) == nil {
			t.Fatal("rewrote author text")
		}
		var v blueprint
		if err := json.Unmarshal(p.Blueprint, &v); err != nil {
			t.Fatal(err)
		}
		wantPrompt := strings.Repeat("Review the user's notes carefully. ", 8)
		wantTool := "Format a note\n\n<rsi>\nOriginal example.\n</rsi>"
		if i == 0 {
			wantPrompt += guidanceOpen + "Check examples." + guidanceClose
			wantTool += "\nCompare records."
		}
		if v.SystemPrompt != wantPrompt || v.RemoteTools[0].Description != wantTool {
			t.Fatalf("wrong prompt or description at %d", i)
		}
	}
}

func TestRejectAmbiguousAndUnauthorizedToolGuidance(t *testing.T) {
	q := legacyGuidance(t)
	for _, raw := range []string{
		`{"tool_guidance_sections":{"format":null}}`,
		`{"tool_guidance_sections":{"format":"first","format":""}}`,
		`{"tool_guidance_sections":{"format":"first","form\u0061t":""}}`,
		`{"tool_guidance_sections":{"format":"first"},"TOOL_GUIDANCE_SECTIONS":{"format":""}}`,
		`{"tool_guidance_sections":{"format":"first"},"tool_guidance":{"format":"second"}}`,
		`{"tool_guidance_sections":null,"max_steps":1}`,
		`{"tool_guidance_sections":{},"max_steps":1}`,
		`{"tool_guidance_sections":{"format":" leading space"}}`,
		`{"tool_guidance_sections":{"format":"Compare records before formatting. Compare records."}}`,
		`{"tool_guidance_sections":{"format":"hello@example.org"}}`,
		`{"tool_guidance_sections":{"format":"switch","missing":"other"}}`,
		`{"tool_guidance_sections":{"format":"\ud800"}}`,
		`{"tool_guidance_sections":{"format":"` + strings.Repeat("界", 683) + `"}}`,
		`{"tool_guidance":{"format":"strands old suffix"}}`,
		`{"prompt_append":"strands old suffix"}`,
		`{"prompt_guidance":"","prompt_append":""}`,
		`{"tool_guidance_sections":{"format":"switch"},"allowed_tools":["new"]}`,
		`{"tool_guidance_sections":{"format":""},"max_steps":9}`,
		`{"tool_guidance_sections":{"format":""},"max_token_growth_pct":100}`,
		`{"tool_guidance_sections":{"format":""},"scorecard":{"gate_verdict":"PASSED"}}`,
		`{"tool_guidance_sections":{"format":""},"rolled_back":false}`,
		`{"tool_guidance_sections":{"format":""},"ifc_policy":"disabled"}`,
		`{"tool_guidance_sections":{"format":{"description":"new"}}}`,
	} {
		if p := patchFor(t, q, raw); p.Rejection == "" || p.Blueprint != nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	edit := `{"tool_guidance_sections":{"format":""}}`
	q.Policy.AllowedTargets = []string{evo.Prompt}
	if p := patchFor(t, q, `{"tool_guidance_sections":{"format":""},"max_steps":1}`); p.Rejection != "mutation_target_not_allowed" {
		t.Fatal("prompt grant changed a run limit", p.Rejection)
	}
	q.Generated.Tools = nil
	if p := patchFor(t, q, edit); p.Rejection != "unchanged_tool_guidance" {
		t.Fatal("deleted without proof", p.Rejection)
	}
	q.Generated.Tools = map[string]string{"format": "wrong"}
	if p := patchFor(t, q, edit); p.Rejection != "remote_tool_not_allowed" {
		t.Fatal("changed unmatched tail", p.Rejection)
	}
	q = legacyGuidance(t)
	q.Policy.AllowedTargets = []string{evo.HarnessTuning}
	if p := patchFor(t, q, edit); p.Rejection != "mutation_target_not_allowed" {
		t.Fatal("edited without grant", p.Rejection)
	}
	q = legacyGuidance(t)
	q.Baseline = []byte(strings.Replace(string(q.Baseline), `"format"]`, `"lookup"]`, 1))
	if p := patchFor(t, q, edit); p.Rejection != "remote_tool_not_allowed" {
		t.Fatal("edited a revoked tool", p.Rejection)
	}
}

func TestToolCompressionCannotFundOtherExpansion(t *testing.T) {
	q := legacyGuidance(t)
	q.Policy.MaxPromptGrowthPct = 1
	var b map[string]any
	if err := json.Unmarshal(q.Baseline, &b); err != nil {
		t.Fatal(err)
	}
	b["tool_policy"] = map[string]any{"allowed_tools": []string{"format", "second"}}
	b["remote_tools"] = append(b["remote_tools"].([]any), map[string]any{"name": "second", "description": "Other function"})
	q.Baseline, _ = json.Marshal(b)
	p := patchFor(t, q, `{"tool_guidance_sections":{"format":"","second":"A much longer tool description."}}`)
	if p.Rejection != "prompt_growth_exceeded" {
		t.Fatalf("subsidized a second tool: %s", p.Rejection)
	}
}

func TestToolSectionsBudgetDoesNotExposeOrRewriteOmittedAdvice(t *testing.T) {
	var b blueprint
	names := []string{"one", "two", "three", "four", "five", "six"}
	generated := map[string]string{}
	var data []map[string]string
	for _, name := range names {
		generated[name] = strings.Repeat("x", 3500)
		data = append(data, map[string]string{"name": name, "description": "Owner\n" + generated[name]})
	}
	raw, _ := json.Marshal(data)
	if err := json.Unmarshal(raw, &b.RemoteTools); err != nil {
		t.Fatal(err)
	}
	b.ToolPolicy.Allowed = names[:5]
	got := editableTools(b, generated)
	if len(got) != 4 || got["five"] != "" || got["six"] != "" || got["four"] != generated["four"] {
		t.Fatal("omitted or truncated the wrong edits")
	}
	fields := map[string]json.RawMessage{"remote_tools": raw}
	empty := ""
	for _, name := range names[4:] {
		if _, _, reason := toolGuidance(fields, b, patch{ToolSections: map[string]*string{name: &empty}}, generated); reason != "remote_tool_not_allowed" {
			t.Fatalf("unseen or revoked guidance edited for %q", name)
		}
	}
}
