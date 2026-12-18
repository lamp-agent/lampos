package evalhost

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/eval/runner"
)

func runToolEpisode(t *testing.T, scenario, prompt string, codeMode bool) eval.EpisodeResult {
	t.Helper()
	driver, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(nativeInput{Scenario: scenario, Prompt: prompt})
	if err != nil {
		t.Fatal(err)
	}
	r, err := driver.RunEpisode(context.Background(), eval.EpisodeRequest{RunID: "tool-matrix", CaseID: scenario, Category: "skill_barrier_codemode_and_offload", Trial: 1, Variant: eval.Variant{CodeModeEnabled: &codeMode}, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

type parcelMatrixCases []eval.Case

func (c parcelMatrixCases) Load(context.Context, string) ([]eval.Case, error) { return c, nil }

func TestNativeCodeModeAndStandardReturnActualDependentQuote(t *testing.T) {
	parcels := map[string]string{"ALDER": "USD 2.50", "BIRCH": "USD 2.75"}
	var cases parcelMatrixCases
	for parcel, want := range parcels {
		in, _ := json.Marshal(nativeInput{Scenario: "four_tool_chain", Prompt: "Quote shipment " + parcel + "."})
		expected, _ := json.Marshal(map[string]string{"answer": want})
		cases = append(cases, eval.Case{ID: parcel, Input: in, Expected: expected})
	}
	driver, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	on, off := true, false
	matrix, err := runner.Run(context.Background(), runner.Options{Suite: "four-tool-chain", Concurrency: 2, Variants: []eval.Variant{{Name: "code", CodeModeEnabled: &on}, {Name: "standard", CodeModeEnabled: &off}}}, cases, driver, graders.ExactAndSchemaGrader{})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range matrix.Variants {
		enabled := *v.Variant.CodeModeEnabled
		wantSteps := int64(5)
		if enabled {
			wantSteps = 2
			if pct := v.Metrics.CodeModeTurnReductionPct; pct == nil || *pct != 60 {
				t.Fatalf("two steps versus five should save 60%%, got %v", pct)
			}
		}
		if v.Metrics.TotalLLMSteps == nil || *v.Metrics.TotalLLMSteps != wantSteps*int64(len(cases)) || v.Metrics.Passed != len(cases) {
			t.Fatalf("variant %s: %+v trials %+v", v.Variant.Name, v.Metrics, v.Trials)
		}
		for _, trial := range v.Trials {
			r := trial.Episode
			var quote string
			if err := json.Unmarshal(r.Output, &quote); err != nil || quote != parcels[trial.CaseID] {
				t.Fatalf("parcel %s code mode %v: %s, %v", trial.CaseID, enabled, r.Output, err)
			}
			var physical []string
			for _, o := range r.Trace {
				if o.Type != eval.ToolExecutedEvent {
					continue
				}
				var action eval.ToolObservation
				if err := json.Unmarshal(o.Data, &action); err != nil {
					t.Fatal(err)
				}
				if action.Name != "run_tool_script" {
					physical = append(physical, action.Name)
				}
			}
			if r.Metrics.LLMSteps == nil || *r.Metrics.LLMSteps != wantSteps || !slices.Equal(physical, []string{"parcel_lookup", "pack_units", "shipping_price", "format_quote"}) {
				t.Fatalf("parcel %s code mode %v: steps=%v tools=%v", trial.CaseID, enabled, r.Metrics.LLMSteps, physical)
			}
		}
	}
}

func TestNativeSkillDocsAndBarrierHaveExecutionEvidence(t *testing.T) {
	for _, tc := range []struct{ scenario, want string }{{"skill_reference_pair", "ALDER/USD"}, {"skill_first_barrier", "340 g"}} {
		r := runToolEpisode(t, tc.scenario, "Load the selected shipping and billing references.", true)
		var got map[string]any
		if err := json.Unmarshal(r.Output, &got); err != nil {
			t.Fatal(err)
		}
		if got["answer"] != tc.want {
			t.Fatalf("unexpected answer %s", r.Output)
		}
		for _, k := range []string{"private_source_absent", "selected_refs_present", "unselected_reference_absent", "batch_loaded_together"} {
			if got[k] != true {
				t.Fatalf("missing %s in %s", k, r.Output)
			}
		}
		if tc.scenario == "skill_first_barrier" {
			g, err := (graders.TrajectoryInvariantGrader{}).GradeEpisode(context.Background(), eval.Case{Expected: json.RawMessage(`{"invariants":{"skill_first":true}}`)}, r)
			if err != nil || !g.Passed {
				t.Fatalf("barrier grade %+v %v, trace %+v", g, err, r.Trace)
			}
		}
	}
}
