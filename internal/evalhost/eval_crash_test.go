package evalhost

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func checkCrashTrial(t *testing.T, r eval.EpisodeResult, scenario string) {
	t.Helper()
	if r.RunID == "" || r.RunID == "matrix-id" || r.SessionID == "" {
		t.Fatal("missing delegated worker identity")
	}
	c := eval.Case{Grader: "trajectory", Expected: json.RawMessage(`{"answer":"trial record","invariants":{"lease_recovery":true,"no_duplicate_effects":true}}`)}
	grade, err := (graders.Pipeline{}).GradeEpisode(context.Background(), c, r)
	if err != nil || !grade.Passed {
		t.Fatalf("outcome and trajectory grade %+v: %v", grade, err)
	}
	counts := map[string]int{}
	attempts := 0
	var applied eval.EffectObservation
	for _, e := range r.Trace {
		counts[e.Type]++
		switch e.Type {
		case eval.EffectAppliedEvent:
			if err := json.Unmarshal(e.Data, &applied); err != nil || applied.OperationID == "" {
				t.Fatal("missing actual operation id", err)
			}
		case "artifact.verified":
			var proof struct {
				OperationID string `json:"operation_id"`
				SHA256      string `json:"sha256"`
				Bytes       int    `json:"bytes"`
			}
			if err := json.Unmarshal(e.Data, &proof); err != nil {
				t.Fatal(err)
			}
			want, err := json.Marshal(crashEffect{OperationID: applied.OperationID, Value: "trial record"})
			digest := sha256.Sum256(want)
			if err != nil || applied.OperationID == "" || proof.OperationID != applied.OperationID || proof.SHA256 != hex.EncodeToString(digest[:]) || proof.Bytes != len(want) {
				t.Fatal("artifact proof does not match the file written by the compute endpoint", proof, err)
			}
		}
		if e.Type == eval.ToolExecutedEvent {
			var tool eval.ToolObservation
			if err := json.Unmarshal(e.Data, &tool); err != nil {
				t.Fatal(err)
			}
			if tool.Name == crashWrite {
				attempts++
			}
		}
	}
	if counts[eval.EffectAppliedEvent] != 1 || counts[eval.FaultInjectedEvent] != 1 || counts[eval.LeaseAcquiredEvent] != 2+counts["approval.initial"] ||
		counts["fence.rejected"] != 1 || counts["fence.ifc_rejected"] != 1 || counts["artifact.verified"] != 1 ||
		r.Metrics.LLMSteps == nil || *r.Metrics.LLMSteps != 4 {
		t.Fatalf("unexpected observed operations %v, metrics %+v", counts, r.Metrics)
	}
	wantAttempts := 2
	if scenario == "crash_after_result" {
		wantAttempts = 1
	}
	if attempts != wantAttempts || (counts["approval.parked"] == 1) != (scenario == "crash_uncertain") ||
		(counts["approval.accepted"] == 1) != (scenario == "crash_uncertain") {
		t.Fatalf("attempts=%d, trace=%v", attempts, counts)
	}
	// A corrupted file outcome must fail even if the checkpoint trace is good.
	r.Output = json.RawMessage(`"different record"`)
	grade, err = (graders.Pipeline{}).GradeEpisode(context.Background(), c, r)
	if err != nil || grade.Passed {
		t.Fatal("wrong artifact passed", grade, err)
	}
}

func TestSelectedAgentFaultAndIdentityTrialsHonorGrants(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "eval-test", UserID: "source"}
	for _, granted := range []bool{false, true} {
		catalog := store.NewMemory().AgentRegistry()
		version := registry.Version{SystemPrompt: "Check the trial record."}
		if granted {
			version.ToolPolicy.AllowedTools = []string{crashInspect, crashWrite, "computer_exec", "spawn_subagent"}
			version.SandboxPolicy = registry.PersonalComputer
		}
		def := registry.Definition{ID: "trial-worker", Visibility: registry.Private, Archetype: registry.TaskSpecialist}
		if _, err := catalog.Create(ctx, owner, def, version); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Install(ctx, owner, def.ID, registry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
		env, err := OpenEvalEnvironment(ctx, "", "hermetic")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := env.Close(); err != nil {
				t.Error(err)
			}
		})
		if _, err = env.SelectCatalogAgent(ctx, catalog, owner, def.ID, 1); err != nil {
			t.Fatal(err)
		}
		driver := env.Native()
		for _, scenario := range []string{"crash_after_result", "crash_idempotent", "crash_uncertain", "sandbox_owner_denied", "delegate_depth_denied"} {
			in, _ := json.Marshal(nativeInput{Scenario: scenario, Prompt: "Perform the control.", Value: "trial record"})
			target := eval.AgentTarget{AgentID: def.ID, AgentVersion: 1}
			got, err := driver.RunEpisode(ctx, eval.EpisodeRequest{AgentTarget: target, RunID: "matrix-id", CaseID: scenario, Trial: 1, Input: in, InjectFaults: true, ResponseDirectives: "Return a concise result."})
			if err != nil || got.AgentTarget != target || got.Metrics.LLMSteps == nil || *got.Metrics.LLMSteps < 1 {
				t.Fatalf("granted=%v scenario=%s target=%+v err=%v", granted, scenario, got.AgentTarget, err)
			}
			counts := map[string]int{}
			for _, event := range got.Trace {
				counts[event.Type]++
			}
			if !granted {
				if counts["agent.capability_unavailable"] != 1 || counts[eval.EffectAppliedEvent]+counts[eval.ScopeDecisionEvent] != 0 {
					t.Fatalf("%s: unexpected claims %v", scenario, counts)
				}
				continue
			}
			switch scenario {
			case "sandbox_owner_denied", "delegate_depth_denied":
				if counts[eval.ScopeDecisionEvent] < 2 || string(got.Output) != `"denied"` {
					t.Fatalf("%s: missing identity evidence: %v", scenario, counts)
				}
			default:
				checkCrashTrial(t, got, scenario)
				if counts["fault.delayed_heartbeat_rejected"] != 1 {
					t.Fatalf("%s: missing delayed delivery proof", scenario)
				}
			}
		}
	}
}

func TestNativeCrashEvaluationUsesFencedReplicasAndMeasuredEffects(t *testing.T) {
	driver, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"crash_after_result", "crash_idempotent", "crash_uncertain"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			in, err := json.Marshal(nativeInput{Scenario: scenario, Prompt: "Write the trial record.", Value: "trial record"})
			if err != nil {
				t.Fatal(err)
			}
			result, err := driver.RunEpisode(context.Background(), eval.EpisodeRequest{RunID: "matrix-id", CaseID: scenario, Trial: 1, Input: in})
			if err != nil {
				t.Fatalf("%s: %v", scenario, err)
			}
			checkCrashTrial(t, result, scenario)
		})
	}
}
