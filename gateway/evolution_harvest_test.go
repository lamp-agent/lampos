package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func evolutionHarvestFixture(t *testing.T) (*store.Memory, harness.Session, func(string, string) store.Run) {
	t.Helper()
	ctx := t.Context()
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "team-one", UserID: "editor-one"}
	_, room, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	h, err := engine.NewProfileFixture(engine.Config{Store: repo, Durable: evalWorkQueue{repo}, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	turn := func(text, correction string) store.Run {
		t.Helper()
		started, err := h.SubmitRun(ctx, owner, room.ID, newUUID(), engine.TurnInput{Text: text})
		if err != nil {
			t.Fatal(err)
		}
		claimed, err := repo.ClaimRun(ctx, "test-lease", time.Minute)
		if err != nil || claimed == nil || claimed.ID != started.ID {
			t.Fatalf("claim %v, %v", claimed, err)
		}
		r := *claimed
		for i := 0; i < 10 && r.Status == store.RunRunning; i++ {
			r, err = h.ExecuteRunStep(ctx, r)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 && correction != "" {
				if _, err := repo.AddSteer(ctx, owner, room.ID, newUUID(), correction); err != nil {
					t.Fatal(err)
				}
			}
		}
		if r.Status != store.RunCompleted {
			t.Fatal(r.Status)
		}
		return r
	}
	return repo, room, turn
}

func TestEvolutionHarvestReadsOnlyCompletedSignalledRun(t *testing.T) {
	ctx := t.Context()
	repo, room, turn := evolutionHarvestFixture(t)
	first := turn("Export the draft for alice@example.com, internal-project-472.", "")
	turn("Unrelated later request.", "")
	harvest := NewEvolutionHarvester(repo, regexp.MustCompile(`internal-project-[0-9]+`))
	sig := wire.Signal{Kind: "HIGH_STEP_FRICTION_SUCCESS", Owner: room.Owner, AgentID: room.AgentID, AgentVersion: room.AgentVersion, RunID: first.ID, SessionID: room.ID}
	c, err := harvest(ctx, sig)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(c)
	if !strings.Contains(string(c.Expected), "Export the draft") || strings.Count(string(c.Expected), "[redacted]") < 2 || strings.Contains(string(encoded), "later request") || strings.Contains(string(encoded), "alice@") || strings.Contains(string(encoded), "internal-project-") {
		t.Fatalf("wrong or unredacted case: %s", encoded)
	}
	sig.AgentVersion++
	if _, err := harvest(ctx, sig); !errors.Is(err, wire.ErrUnresolvedEvidence) {
		t.Fatal("mismatched revision", err)
	}
	sig.AgentVersion--
	sig.Kind = "EXPLICIT_NEGATIVE_FEEDBACK"
	if _, err := harvest(ctx, sig); !errors.Is(err, wire.ErrUnresolvedEvidence) {
		t.Fatal("rejected answer became a label", err)
	}
	sig.Kind = "HITL_REJECTED"
	sig.SessionID = newUUID()
	if _, err := harvest(ctx, sig); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-session receipt", err)
	}
}

func TestEvolutionHarvestSteerSeparatesOriginalTaskFromOwnerCorrection(t *testing.T) {
	repo, room, turn := evolutionHarvestFixture(t)
	const prompt = "Export the draft."
	const correction = "Use the full name for editor@example.net."
	run := turn(prompt, correction)
	harvest := NewEvolutionHarvester(repo)
	sig := wire.Signal{Kind: "USER_STEER_CORRECTION", Owner: room.Owner, AgentID: room.AgentID, AgentVersion: room.AgentVersion, RunID: run.ID, SessionID: room.ID}
	c, err := harvest(t.Context(), sig)
	if err != nil {
		t.Fatal(err)
	}
	requireCounterfactual(t, c, prompt, "redirected the initial attempt", "Use the full name for [redacted]", "Use the full name for [redacted]")
	sig.RunID = turn("Leave this attempt untouched.", "").ID
	if _, err = harvest(t.Context(), sig); !errors.Is(err, wire.ErrUnresolvedEvidence) {
		t.Fatal("a completed run without an applied steer supplied a correction", err)
	}
}

func TestEvolutionHarvestRewindUsesSubsequentOwnerCorrection(t *testing.T) {
	ctx := t.Context()
	repo, room, turn := evolutionHarvestFixture(t)
	const prompt = "Export the draft for editor@example.net."
	run := turn(prompt, "")
	if _, err := repo.RewindSession(ctx, room.Owner, room.ID, 0); err != nil {
		t.Fatal(err)
	}
	harvest := NewEvolutionHarvester(repo)
	sig := wire.Signal{Kind: "USER_REWIND", Owner: room.Owner, AgentID: room.AgentID, AgentVersion: room.AgentVersion, RunID: run.ID, SessionID: room.ID, CreatedAt: time.Now()}
	if _, err := harvest(ctx, sig); !errors.Is(err, wire.ErrUnresolvedEvidence) {
		t.Fatal("rewound answer supplied its own resolution", err)
	}
	turn(prompt+"\nUse the full heading.", "")
	c, err := harvest(ctx, sig)
	if err != nil {
		t.Fatal(err)
	}
	requireCounterfactual(t, c, "Export the draft for [redacted].", "Export the draft for [redacted].", "Use the full heading.", "Use the full heading.")
}

func TestEvolutionHarvestNegativeFeedbackRequiresLinkedOwnerCorrection(t *testing.T) {
	for _, tc := range []struct {
		name, nextPrompt string
		resolved         bool
	}{
		{"explicit correction", "Export the draft.\nUse the full heading.", true},
		{"unrelated request", "Export the final report.", false},
		{"uncorrected retry", "Export the draft.", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			repo, room, turn := evolutionHarvestFixture(t)
			const prompt = "Export the draft."
			run := turn(prompt, "")
			if err := repo.RecordNegativeFeedback(ctx, room.Owner, run.ID); err != nil {
				t.Fatal(err)
			}
			sig := wire.Signal{Kind: "EXPLICIT_NEGATIVE_FEEDBACK", Owner: room.Owner, AgentID: room.AgentID, AgentVersion: room.AgentVersion, RunID: run.ID, SessionID: room.ID, CreatedAt: time.Now()}
			turn(tc.nextPrompt, "")
			c, err := NewEvolutionHarvester(repo)(ctx, sig)
			if !tc.resolved {
				if !errors.Is(err, wire.ErrUnresolvedEvidence) {
					t.Fatal("unlinked follow-up supplied resolution", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			requireCounterfactual(t, c, prompt, prompt, "Use the full heading.", "Use the full heading.")
		})
	}
}

func TestEvolutionHITLRedactsArgumentLocationsAndRequiresSuccess(t *testing.T) {
	args := portableArguments(json.RawMessage(`{
		"format":"markdown",
		"target_href":"https://example.net/a",
		"file_name":"private.pdf",
		"nested":{"value":"C:\\admin\\workspace","secret":"opaque","token":"other-opaque"}
	}`))
	for _, secret := range []string{"example.net", "private.pdf", "workspace", "opaque"} {
		if strings.Contains(args, secret) {
			t.Fatalf("HITL argument leaked %q in %s", secret, args)
		}
	}
	if !strings.Contains(args, "markdown") {
		t.Fatal("safe corrective argument missing", args)
	}
	for _, invalid := range []string{"null", "abc", `{"status":"ERROR"}`, `{"ok":false}`, `{"status":"DEFERRED_FOR_SKILL_GUIDANCE"}`} {
		if completedEditedTool(json.RawMessage(invalid)) {
			t.Fatal("outcome treated as successfully applied edit", invalid)
		}
	}
	if !completedEditedTool(json.RawMessage(`{"status":"success"}`)) {
		t.Fatal("successful edit outcome was rejected")
	}
}

func requireCounterfactual(t *testing.T, c eval.Case, prompt, failed, correction, reference string) {
	t.Helper()
	var in struct {
		Prompt     string `json:"prompt"`
		Failed     string `json:"failed_attempt_summary"`
		Correction string `json:"human_correction"`
	}
	var expected struct {
		Rubric    string `json:"rubric"`
		Reference string `json:"reference_answer"`
	}
	if c.Grader != "rubric" || json.Unmarshal(c.Input, &in) != nil || json.Unmarshal(c.Expected, &expected) != nil ||
		in.Prompt != prompt || !strings.Contains(in.Failed, failed) || !strings.Contains(in.Correction, correction) ||
		expected.Rubric == "" || !strings.Contains(expected.Reference, reference) ||
		strings.Contains(string(c.Input)+string(c.Expected), "@example.net") || strings.Contains(string(c.Input), "reference_answer") {
		t.Fatalf("wrong counterfactual: %s %s %s", c.Grader, c.Input, c.Expected)
	}
}

func TestEvolutionHighFrictionRequiresFewerStepsAndCorrectAnswer(t *testing.T) {
	base := eval.Case{ID: "harvest-before", Input: json.RawMessage(`{"scenario":"harvested","prompt":"check notes"}`), Expected: json.RawMessage(`{"answer":"correct"}`), Grader: "exact"}
	c, err := requireFewerSteps(base, 3)
	if err != nil || c.ID == base.ID || c.Grader != "trajectory" {
		t.Fatal(c, err)
	}
	for _, tc := range []struct {
		answer string
		steps  int
		pass   bool
	}{{"correct", 2, true}, {"wrong", 2, false}, {"correct", 3, false}, {"correct", 0, false}} {
		output, _ := json.Marshal(tc.answer)
		r := eval.EpisodeResult{Output: output}
		for i := range tc.steps {
			data, _ := json.Marshal(map[string]int{"step": i})
			r.Trace = append(r.Trace, eval.Observation{Type: eval.ModelStepEvent, Data: data})
		}
		g, err := (graders.Pipeline{}).GradeEpisode(t.Context(), c, r)
		if err != nil || g.Passed != tc.pass {
			t.Fatalf("%+v => %+v %v", tc, g, err)
		}
	}
}
