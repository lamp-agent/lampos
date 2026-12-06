package taubench

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
)

func response(v any) (eval.EpisodeResult, error) {
	b, err := json.Marshal(v)
	return eval.EpisodeResult{Output: b}, err
}
func TestHermeticStateAndRepeatedTrials(t *testing.T) {
	r, err := runner.Run(t.Context(), runner.Options{Suite: "taubench", K: 3, Concurrency: 4}, Suite{}, Driver{}, StateGrader{})
	if err != nil {
		t.Fatal(err)
	}
	v := r.Variants[0]
	if len(v.Trials) != 6 || v.Metrics.Passed != 6 || *v.Metrics.PassHatK != 1 {
		t.Fatal(v)
	}
	for _, tr := range v.Trials {
		users, tools := 0, 0
		for _, e := range tr.Episode.Trace {
			switch e.Type {
			case "tau.user_turn":
				users++
			case "tau.business_tool":
				tools++
			}
		}
		if users != 2 || tools != 2 || tr.Grade.Criteria["state"] != 1 {
			t.Fatal(tr)
		}
	}
}
func TestOraclePrivateAndReplyCannotForgeState(t *testing.T) {
	cases, err := (Suite{}).Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	c := cases[0]
	var want oracle
	json.Unmarshal(c.Expected, &want)
	calls := 0
	d := Driver{Agent: func(_ context.Context, r eval.EpisodeRequest, h []Message, p string) (eval.EpisodeResult, error) {
		if len(r.Input) != 0 || strings.Contains(p, want.Hash) || strings.Contains(p, "Confirm only after") {
			t.Fatal("private task data leaked to agent")
		}
		calls++
		return response(decision{Reply: "Your order is cancelled."})
	}}
	r, err := d.RunEpisode(t.Context(), eval.EpisodeRequest{Input: c.Input})
	if err != nil {
		t.Fatal(err)
	}
	g, err := (StateGrader{}).GradeEpisode(t.Context(), c, r)
	if err != nil || g.Passed || g.Criteria["outputs"] != 1 || g.Criteria["state"] != 0 || calls != 2 {
		t.Fatal(g, err, calls)
	}
}
func TestConfiguredUserSimulatorSeesConversationButNoOracleOrToolState(t *testing.T) {
	cases, _ := (Suite{}).Load(t.Context(), "")
	c := cases[0]
	var want oracle
	json.Unmarshal(c.Expected, &want)
	turn := 0
	d := Driver{Simulator: func(_ context.Context, r eval.EpisodeRequest, h []Message, p string) (eval.EpisodeResult, error) {
		if !strings.Contains(p, "Confirm only after") || strings.Contains(p, want.Hash) || len(r.Input) > 0 {
			t.Fatal("bad simulator input")
		}
		for _, m := range h {
			if m.Role == "tool" || strings.Contains(m.Text, `"status":`) {
				t.Fatal("private business state sent to customer")
			}
		}
		turn++
		switch turn {
		case 1:
			return response("Please cancel order #R100.")
		case 2:
			if len(h) != 2 {
				t.Fatal(h)
			}
			return response("Yes, ordered by mistake.")
		default:
			return response("###STOP###")
		}
	}}
	r, err := d.RunEpisode(t.Context(), eval.EpisodeRequest{Input: c.Input})
	if err != nil {
		t.Fatal(err)
	}
	g, err := (StateGrader{}).GradeEpisode(t.Context(), c, r)
	if err != nil || !g.Passed || turn != 3 {
		t.Fatal(g, err, turn)
	}
}

func TestMountedOfficialDatasetAndBusinessUpdate(t *testing.T) {
	dir := os.Getenv("LAMP_TAU_TEST_DATASET")
	if dir == "" {
		t.Skip("set to pinned Sierra tau-bench checkout")
	}
	cases, err := (Suite{}).Load(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) != 165 {
		t.Fatalf("official split: %d", len(cases))
	}
	i := slices.IndexFunc(cases, func(c eval.Case) bool { return c.ID == "tau-retail-17" })
	if i < 0 {
		t.Fatal("missing official selected case")
	}
	c := cases[i]
	var in input
	json.Unmarshal(c.Input, &in)
	sim := func(_ context.Context, r eval.EpisodeRequest, h []Message, p string) (eval.EpisodeResult, error) {
		if len(r.Input) > 0 || strings.Contains(p, "db_sha256") {
			t.Fatal("oracle in simulator request")
		}
		switch len(h) {
		case 0:
			return response("I am Fatima Johnson, 78712. Please change #W8665881 to suite 641.")
		case 2:
			return response("Yes, change the suite to Suite 641 and keep the rest.")
		default:
			return response("###STOP###")
		}
	}
	var address map[string]any
	agent := func(_ context.Context, r eval.EpisodeRequest, h []Message, p string) (eval.EpisodeResult, error) {
		if len(r.Input) > 0 || strings.Contains(p, "db_sha256") {
			t.Fatal("oracle in agent request")
		}
		_, latest, _ := strings.Cut(p, "\nLatest ")
		switch {
		case strings.HasPrefix(latest, "user message: I am"):
			return response(decision{Action: &action{"get_order_details", map[string]any{"order_id": "#W8665881"}}})
		case strings.HasPrefix(latest, "tool message: ") && address == nil:
			var order struct{ Address map[string]any }
			if err := json.Unmarshal([]byte(strings.TrimPrefix(latest, "tool message: ")), &order); err != nil || order.Address == nil {
				t.Fatal("missing lookup observation", err)
			}
			address = order.Address
			return response(decision{Reply: "I located the order. Confirm the new suite?"})
		case strings.HasPrefix(latest, "user message: Yes"):
			address["order_id"] = "#W8665881"
			address["address2"] = "Suite 641"
			return response(decision{Action: &action{"modify_pending_order_address", address}})
		default:
			return response(decision{Reply: "The updated delivery address now includes Suite 641."})
		}
	}
	d := Driver{DatasetDir: dir, Simulator: sim, Agent: agent}
	r, err := d.RunEpisode(t.Context(), eval.EpisodeRequest{Input: c.Input})
	if err != nil {
		t.Fatal(err)
	}
	g, err := (StateGrader{}).GradeEpisode(t.Context(), c, r)
	if err != nil || !g.Passed {
		t.Fatal(g, err)
	}
	t.Logf("official cases=%d, task=%s, grade=%v", len(cases), c.ID, g.Criteria)
}
