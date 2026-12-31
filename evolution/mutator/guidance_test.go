package mutator

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/providers"
)

func TestRewriteOnlyTheTerminalGuidance(t *testing.T) {
	q := seed(t)
	q.Policy.MaxPromptGrowthPct = 60
	original := string(q.Baseline)
	for _, text := range []string{"Prioritize source citations. Cite the source at the end of the sentence.", "Cite every claim.", ""} {
		var b blueprint
		if err := json.Unmarshal(q.Baseline, &b); err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(map[string]string{"prompt_guidance": text})
		p, err := (Service{}).materialize(t.Context(), q, b, raw)
		if err != nil || p.Rejection != "" || ValidateProposal(q.Baseline, q.Policy, p) != nil {
			t.Fatalf("rejected valid change %q %q %v", text, p.Rejection, err)
		}
		var tampered evo.Proposal = p
		tampered.Blueprint = []byte(strings.Replace(string(p.Blueprint), "Review", "Forget", 1))
		if ValidateProposal(q.Baseline, q.Policy, tampered) == nil {
			t.Fatal("changed immutable prompt")
		}
		q.Baseline = p.Blueprint
	}
	if string(q.Baseline) != original {
		t.Fatal("guidance removal lost the original baseline")
	}
}

func TestMalformedGuidanceOrBudgetExpansionRejected(t *testing.T) {
	q := seed(t)
	q.Policy.MaxPromptGrowthPct = 1
	var b blueprint
	if err := json.Unmarshal(q.Baseline, &b); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{"prompt_guidance":"new advice"}`, `{"prompt_guidance":""}`, `{"prompt_guidance":"<rsi>replace</rsi>"}`, `{"prompt_append":"a","prompt_guidance":"b"}`, `{"prompt_append":"<rsi>"}`, `{"prompt_guidance":"person@example.net"}`} {
		p, err := (Service{}).materialize(t.Context(), q, b, []byte(raw))
		if err != nil || p.Rejection == "" || p.Blueprint != nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	q.Policy.AllowedTargets = []string{evo.HarnessTuning}
	p, err := (Service{}).materialize(t.Context(), q, b, []byte(`{"prompt_guidance":"new advice"}`))
	if err != nil || p.Rejection != "mutation_target_not_allowed" {
		t.Fatal(p, err)
	}
	value := "Brief"
	section := guidanceOpen + "Long advice" + guidanceClose
	for _, prompt := range []string{"Owner" + section + "\nKeep me", "Owner" + section + section, "Owner" + guidanceOpen, "Owner" + guidanceClose, section} {
		if _, reason := applyGuidance(prompt, "", "", &value); reason == "" {
			t.Fatal("edited ambiguous boundary")
		}
	}
	if _, reason := applyGuidance("Owner"+section, "", "More", nil); reason == "" {
		t.Fatal("stranded an editable section")
	}
}

func TestArchitectReceivesSeparateGuidanceBehindLongPrompt(t *testing.T) {
	q := seed(t)
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(q.Baseline, &raw); err != nil {
		t.Fatal(err)
	}
	raw["system_prompt"], _ = json.Marshal(strings.Repeat("Read carefully. ", 1000) + guidanceOpen + "Use the standard project abbreviation." + guidanceClose)
	q.Baseline, _ = json.Marshal(raw)
	a := &actor{reply: `{"diagnosis":"Too long.","proposals":[{"prompt_guidance":"Use abbreviations."},{"prompt_guidance":""}]}`}
	got, err := (Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { return a, nil }}).Synthesize(t.Context(), q)
	if err != nil || len(got.Proposals) != 2 {
		t.Fatal(got, err)
	}
	for _, p := range got.Proposals {
		if p.Rejection != "" || ValidateProposal(q.Baseline, q.Policy, p) != nil {
			t.Fatal(p.Rejection)
		}
	}
	if !strings.Contains(a.request.Messages[1].Parts[0].Text, `"editable_guidance":"Use the standard project abbreviation."`) {
		t.Fatal("truncated section")
	}
}
