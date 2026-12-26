package mutator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

type actor struct {
	providers.Loopback
	request providers.ChatRequest
	reply   string
}

func (a *actor) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	a.request = q
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: a.reply}}}, FinishReason: "stop"}, nil
}

func seed(t *testing.T) evo.SynthesisRequest {
	t.Helper()
	base := map[string]any{"agent_id": "note-author", "version": 1, "system_prompt": strings.Repeat("Review the user's notes carefully. ", 8), "sandbox_policy": api.AgentSandboxEphemeral,
		"tool_policy":      map[string]any{"allowed_tools": []string{"run_skill_script", "load_skills", "format"}, "allowed_mcp_servers": []string{"records"}},
		"harness_defaults": map[string]int{"max_steps": 8, "max_recent_turns": 10}, "future_ceiling": "persist-this-as-is",
		"remote_tools": []map[string]any{{"name": "format", "description": "Format a note", "headers": map[string]string{"X-App-Key": "secret:PRIVATE_HEADER"}, "endpoint_url": "https://service.private"}}}
	raw, _ := json.Marshal(base)
	return evo.SynthesisRequest{AgentID: "note-author", BaselineVersion: 1, Baseline: raw, Policy: evo.Policy{Enabled: true, Mode: evo.SuggestOnly, AllowedTargets: []string{evo.Prompt, evo.HarnessTuning, evo.SkillCrystallization}}, Inputs: []json.RawMessage{json.RawMessage(`{"prompt":"Summarize note for hello@example.com","expected":"oracle value","history":[{"role":"user","text":"Use unique labels only"}]}`)}, Rejections: []string{"Repeated suggestion failed"}}
}

func TestArchitectFinalAnswerCountsStayWithVisibleObservations(t *testing.T) {
	q := seed(t)
	q.Generation, q.Policy.MaxGenerations = 2, 2
	q.Inputs = append(q.Inputs, json.RawMessage(`{"prompt":"Review a delivery","synthetic_event":"{}"}`))
	m := &evo.TrainingMeasurement{K: 3, Cases: 2, Samples: []evo.TrainingSample{
		{Index: 1, Before: 3, After: 2, FinalAnswerFailures: &[2]int{2, 0}, ToolCallFailures: &[2]int{1, 2}},
	}}
	q.Iteration = []evo.TrainingFeedback{{Ordinal: 1, Measurement: m}}
	a := &actor{reply: `{"diagnosis":"Check format.","proposals":[{"prompt_append":"Check required fields."},{"prompt_append":"Verify note length."}]}`}
	resolved := 0
	s := Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		resolved++
		return a, nil
	}}
	if _, err := s.Synthesize(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	raw := a.request.Messages[1].Parts[0].Text
	if !strings.Contains(raw, `"final_answer_failures":[2,0]`) || !strings.Contains(raw, `"tool_call_failures":[1,2]`) ||
		strings.Contains(raw, "oracle value") || strings.Contains(raw, "final_answers") {
		t.Fatal("lost measured counts or disclosed grading data")
	}
	for _, row := range []evo.TrainingSample{
		{Index: 2, Before: 3, FinalAnswerFailures: &[2]int{2, 0}},
		{Index: 3, Before: 3, FinalAnswerFailures: &[2]int{2, 0}},
		{Index: 1, Before: 1, FinalAnswerFailures: &[2]int{2, 0}},
		{Index: 1, Before: 1, FinalAnswerFailures: &[2]int{0, -1}},
		{Index: 1, Before: 4, FinalAnswerFailures: &[2]int{4, 0}},
		{Index: 1, FinalAnswerFailures: &[2]int{0, 0}},
	} {
		m.Samples[0] = row
		if _, err := s.Synthesize(t.Context(), q); err == nil || resolved != 1 {
			t.Fatal("invalid counts or an unexposed sample reached the model")
		}
	}
}

func TestArchitectCountsPrematureTrialsOnlyForVisibleToolSamples(t *testing.T) {
	q := seed(t)
	q.Generation, q.Policy.MaxGenerations = 2, 2
	q.Inputs = []json.RawMessage{
		json.RawMessage(`{"prompt":"Handle a request","tool_fixtures":[{"stage":1,"name":"private-tool","arguments":"private-args","result":"private-result"}],"expected":"private-oracle","state_check":{"initial":{"order":"private-value"}}}`),
		json.RawMessage(`{"prompt":"Handle another request"}`),
		json.RawMessage(`{"prompt":"Report an event","synthetic_event":"{}"}`),
	}
	m := &evo.TrainingMeasurement{K: 3, Cases: 3, Samples: []evo.TrainingSample{
		{Index: 1, Before: 3, After: 2, ToolCallFailures: &[2]int{3, 2}, ToolOrderFailures: &[2]int{2, 0},
			BusinessStateFailures: &[2]int{2, 1}, BusinessEffectsFailures: &[2]int{0, 2}},
		{Index: 2, Before: 1, After: 2, ToolCallFailures: &[2]int{1, 2}},
	}}
	q.Iteration = []evo.TrainingFeedback{{Ordinal: 1, Measurement: m}}
	a := &actor{reply: `{"diagnosis":"Check dependencies.","proposals":[{"prompt_append":"Wait for results."},{"prompt_append":"Check the prior result."}]}`}
	resolved := 0
	s := Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		resolved++
		return a, nil
	}}
	if _, err := s.Synthesize(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	system, payload := a.request.Messages[0].Parts[0].Text, a.request.Messages[1].Parts[0].Text
	if !strings.Contains(system, "tool_order_failures") || !strings.Contains(system, "no early request") ||
		strings.Count(payload, "tool_order_failures") != 1 || !strings.Contains(payload, `"tool_order_failures":[2,0]`) ||
		!strings.Contains(payload, `"tool_call_failures":[3,2]`) {
		t.Fatal("missing measured early requests or fabricated an unordered measurement")
	}
	if !strings.Contains(system, "business_effects_failures") || !strings.Contains(payload, `"business_state_failures":[2,1]`) ||
		!strings.Contains(payload, `"business_effects_failures":[0,2]`) {
		t.Fatal("business outcome counts lost during synthesis")
	}
	for _, private := range []string{"private-", "tool_fixtures", "fixture_order", "state_check", "case_id", `"stage"`} {
		if strings.Contains(payload, private) {
			t.Fatal("private replay data entered synthesis", private)
		}
	}
	for _, bad := range []evo.TrainingSample{
		{Index: 1, Before: 1, ToolOrderFailures: &[2]int{}},
		{Index: 1, Before: 1, ToolCallFailures: &[2]int{}, ToolOrderFailures: &[2]int{}, BusinessStateFailures: &[2]int{}},
		{Index: 1, Before: 1, ToolCallFailures: &[2]int{}, ToolOrderFailures: &[2]int{}, BusinessStateFailures: &[2]int{}, BusinessEffectsFailures: &[2]int{0, 1}},
		{Index: 1, Before: 2, ToolCallFailures: &[2]int{1, 0}, ToolOrderFailures: &[2]int{2, 0}},
		{Index: 1, Before: 1, After: 3, ToolCallFailures: &[2]int{1, 1}, ToolOrderFailures: &[2]int{1, 2}},
		{Index: 1, Before: 1, ToolCallFailures: &[2]int{2, 0}, ToolOrderFailures: &[2]int{1, 0}},
		{Index: 1, Before: 1, ToolCallFailures: &[2]int{1, 0}, ToolOrderFailures: &[2]int{-1, 0}},
		{Index: 3, Before: 1, ToolCallFailures: &[2]int{1, 0}, ToolOrderFailures: &[2]int{1, 0}},
		{Index: 4, Before: 1, ToolCallFailures: &[2]int{1, 0}, ToolOrderFailures: &[2]int{1, 0}},
	} {
		m.Samples[0] = bad
		if _, err := s.Synthesize(t.Context(), q); err == nil || resolved != 1 {
			t.Fatal("malformed tool counts reached the provider")
		}
	}
}

func TestArchitectPublishesScopedSkillAndPromptCandidates(t *testing.T) {
	q := seed(t)
	snapshot := bytes.Clone(q.Baseline)
	a := &actor{reply: `{"diagnosis":"Repeated labels.","proposals":[{"skill":{"name":"dedup-labels","description":"Remove duplicate labels","guidance":"Use the supplied labels.\r\nPreserve ordering.","reference":"# Input\r\nList of strings.","transform":"unique_strings"}},{"prompt_append":"Check for duplicates.","max_steps":6,"tool_guidance":{"format":"Use unique labels."}}]}`}
	cas := skillbundle.NewMemory()
	s := Service{Bundles: cas, Resolve: func(ctx context.Context, r providers.Role) (providers.ChatProvider, error) {
		if r != providers.EvolutionArchitect {
			t.Fatalf("role=%s", r)
		}
		return a, nil
	}}
	got, err := s.Synthesize(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	wire := a.request.Messages[1].Parts[0].Text
	for _, unwanted := range []string{"PRIVATE_HEADER", "service.private", "hello@example.com", "oracle value"} {
		if strings.Contains(wire, unwanted) {
			t.Fatalf("architect saw %s", unwanted)
		}
	}
	for _, want := range []string{"Repeated suggestion failed", "Use unique labels only", "[redacted]"} {
		if !strings.Contains(wire, want) {
			t.Fatalf("missing %s", want)
		}
	}
	if len(got.Proposals) != 2 || got.Proposals[0].Rejection != "" || got.Proposals[1].Rejection != "" || len(got.Proposals[0].SkillDigests) != 1 {
		t.Fatalf("%+v", got)
	}
	digest := got.Proposals[0].SkillDigests[0]
	object, err := cas.OpenBundle(t.Context(), digest)
	if err != nil {
		t.Fatal(err)
	}
	defer object.Close()
	files := map[string]string{}
	name, err := skillbundle.ReadManifest(t.Context(), digest, object, func(name string, _ int64, r io.Reader) error {
		b, err := io.ReadAll(r)
		files[name] = string(b)
		return err
	})
	if err != nil || name != "dedup-labels" || !strings.Contains(files["scripts/transform.py"], "dict.fromkeys") || strings.Contains(files["references/notes.md"], "\r") {
		t.Fatalf("name=%s err=%v", name, err)
	}
	again, err := s.Synthesize(t.Context(), q)
	if err != nil || again.Proposals[0].SkillDigests[0] != digest {
		t.Fatal("non-deterministic bundle", err)
	}
	for _, p := range got.Proposals {
		if !bytes.Contains(p.Blueprint, []byte("persist-this-as-is")) || !bytes.Contains(p.Blueprint, []byte("PRIVATE_HEADER")) {
			t.Fatal("lost immutable baseline fields")
		}
	}
	if !bytes.Equal(q.Baseline, snapshot) {
		t.Fatal("modified the baseline")
	}
}

func TestProposalCannotChangeCapabilitiesOrExpandBudgets(t *testing.T) {
	q := seed(t)
	var b blueprint
	if err := json.Unmarshal(q.Baseline, &b); err != nil {
		t.Fatal(err)
	}
	for _, patch := range []string{`{"sandbox_policy":"PERSONAL_COMPUTER"}`, `{"tool_policy":{"allowed_tools":["new_tool"]}}`, `{"tool_guidance":{"unknown":"Retry"}}`, `{"max_steps":0}`, `{"max_steps":9}`, `{"graders":[]}`, `{"skill":{"name":"guide","description":"Guide","guidance":"Read","transform":"custom"}}`, `{"skill":{"name":"guide","guidance":"Read","files":{"scripts/new.py":"none"}}}`, `{"prompt_append":"` + strings.Repeat("界", 80) + `"}`} {
		p, err := (Service{}).materialize(t.Context(), q, b, []byte(patch))
		if err != nil || p.Rejection == "" || p.Blueprint != nil {
			t.Fatalf("accepted %s (%v)", patch, err)
		}
	}
	b.SandboxPolicy = api.AgentSandboxNone
	p, err := (Service{}).materialize(t.Context(), q, b, []byte(`{"skill":{"name":"guide","description":"Guide","guidance":"Read","transform":"trim_lines"}}`))
	if err != nil || p.Rejection != "skill_script_outside_parent_grant" {
		t.Fatalf("outside sandbox grant: %+v, %v", p, err)
	}
	q.Policy.AllowedTargets = []string{evo.Prompt}
	p, err = (Service{}).materialize(t.Context(), q, b, []byte(`{"max_steps":2}`))
	if err != nil || p.Rejection != "mutation_target_not_allowed" {
		t.Fatal(p, err)
	}
}

func TestValidatePersistedProposalChecksBlueprintAndExactMount(t *testing.T) {
	q := seed(t)
	var base map[string]json.RawMessage
	if err := json.Unmarshal(q.Baseline, &base); err != nil {
		t.Fatal(err)
	}
	base["mounted_skills"], _ = json.Marshal([]api.MountedSkill{{SkillName: "notes", BundleDigest: strings.Repeat("0", 64), AutoExposeReferences: true}})
	q.Baseline, _ = json.Marshal(base)
	q.Policy, _ = q.Policy.Normalized()
	var b blueprint
	if err := json.Unmarshal(q.Baseline, &b); err != nil {
		t.Fatal(err)
	}
	p, err := (Service{Bundles: skillbundle.NewMemory()}).materialize(t.Context(), q, b, []byte(`{"skill":{"name":"notes","description":"Notes","guidance":"Review notes."}}`))
	if err != nil || p.Rejection != "" {
		t.Fatalf("build proposal: %v, %s", err, p.Rejection)
	}
	if err := ValidateProposal(q.Baseline, q.Policy, p); err != nil {
		t.Fatal(err)
	}
	var next blueprint
	if err := json.Unmarshal(p.Blueprint, &next); err != nil {
		t.Fatal(err)
	}
	if len(next.Mounted) != 1 || !next.Mounted[0].AutoExposeReferences || next.Mounted[0].BundleDigest != p.SkillDigests[0] {
		t.Fatal("expected existing skill to retain mount policy and get a fresh digest")
	}
	tampered := p
	tampered.SkillDigests = []string{strings.Repeat("f", 64)}
	if ValidateProposal(q.Baseline, q.Policy, tampered) == nil {
		t.Fatal("accepted unrelated CAS grant")
	}
	tampered = p
	var amended map[string]json.RawMessage
	if err := json.Unmarshal(p.Blueprint, &amended); err != nil {
		t.Fatal(err)
	}
	for field, value := range map[string]string{
		"sandbox_policy": `"PERSONAL_COMPUTER"`, "ifc_policy": `"AUDIT_ONLY"`,
		"block_unaligned": `false`, "allowed_egress_domains": `["reports.example"]`,
	} {
		original, exists := amended[field]
		amended[field] = json.RawMessage(value)
		tampered.Blueprint, _ = json.Marshal(amended)
		if ValidateProposal(q.Baseline, q.Policy, tampered) == nil {
			t.Errorf("accepted undeclared %s change", field)
		}
		if exists {
			amended[field] = original
		} else {
			delete(amended, field)
		}
	}
}

func TestPromptBudgetCountsTextAcrossLanguages(t *testing.T) {
	q := seed(t)
	q.Policy, _ = q.Policy.Normalized()
	var base map[string]json.RawMessage
	if err := json.Unmarshal(q.Baseline, &base); err != nil {
		t.Fatal(err)
	}
	base["system_prompt"], _ = json.Marshal(strings.Repeat("校", 100))
	q.Baseline, _ = json.Marshal(base)
	var b blueprint
	if err := json.Unmarshal(q.Baseline, &b); err != nil {
		t.Fatal(err)
	}
	p, err := (Service{}).materialize(t.Context(), q, b, []byte(`{"prompt_append":"Check every record."}`))
	if err != nil || p.Rejection != "prompt_growth_exceeded" {
		t.Fatalf("growth must fit token and byte budgets: %v %s", err, p.Rejection)
	}
}
