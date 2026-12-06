package graders

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

func TestPlatformGradesRejectMissingAndContradictoryReceipts(t *testing.T) {
	ctx := context.Background()
	c := eval.Case{Expected: json.RawMessage(`{"event":"platform.rewind","fields":{"git_head":"ref: refs/heads/main\n","distinct_safety":true}}`)}
	grade := func(trace eval.Trajectory) bool {
		t.Helper()
		g, err := (PlanSwarmAndRewindGrader{}).GradeEpisode(ctx, c, eval.EpisodeResult{Trace: trace})
		if err != nil {
			t.Fatal(err)
		}
		return g.Passed
	}
	valid := eval.Observation{Type: "platform.rewind", Data: json.RawMessage(`{"git_head":"ref: refs/heads/main\n","distinct_safety":true}`)}
	edited := eval.Observation{Type: valid.Type, Data: json.RawMessage(`{"git_head":"ref: refs/heads/old\n","distinct_safety":true}`)}
	if !grade(eval.Trajectory{valid}) || grade(nil) || grade(eval.Trajectory{edited}) || grade(eval.Trajectory{edited, valid}) {
		t.Fatal("rewind grade failed to distinguish missing, conflicting or modified evidence")
	}
}
func TestCanvasGradeRequiresBothHumanEditAndHydration(t *testing.T) {
	c := eval.Case{Expected: json.RawMessage(`{"event":"platform.canvas","fields":{"content":"Human\nAgent","revision":3}}`)}
	both := eval.Observation{Type: "platform.canvas", Data: json.RawMessage(`{"content":"Human\nAgent","revision":3}`)}
	grade := func(edit eval.Observation, view string) bool {
		t.Helper()
		g, err := (CanvasAndBFFStreamGrader{}).GradeEpisode(t.Context(), c, eval.EpisodeResult{Trace: eval.Trajectory{edit, {Type: "bff.view", Data: json.RawMessage(view)}}})
		if err != nil {
			t.Fatal(err)
		}
		return g.Passed
	}
	for _, mode := range []string{"bff", "agent-api"} {
		g, err := (CanvasAndBFFStreamGrader{}).GradeEpisode(t.Context(), c, eval.EpisodeResult{Mode: mode, Trace: eval.Trajectory{both}})
		if err != nil || g.Passed != (mode == "agent-api") {
			t.Fatalf("%s accepted wrong evidence: %v, %v", mode, g, err)
		}
	}
	const valid = `{"completed":true,"hydrates":1,"matched_canvas":true,"tag_leaks":0}`
	if !grade(both, valid) {
		t.Fatal("valid observed merge and hydration failed")
	}
	for _, broken := range []string{`{"completed":true,"hydrates":1,"matched_canvas":false}`, `{"completed":true,"hydrates":1,"matched_canvas":true,"tag_leaks":1}`, `{"completed":true,"hydrates":0,"matched_canvas":true}`} {
		if grade(both, broken) {
			t.Fatalf("bad presentation accepted: %s", broken)
		}
	}
	both.Data = json.RawMessage(`{"content":"Agent","revision":3}`)
	if grade(both, valid) {
		t.Fatal("lost human edit accepted")
	}
}
