package graders

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

func check(t *testing.T, p Pipeline, kind, expected, output string, trace eval.Trajectory) (eval.Grade, error) {
	t.Helper()
	return p.GradeEpisode(context.Background(), eval.Case{ID: "sample", Grader: kind, Expected: json.RawMessage(expected)}, eval.EpisodeResult{Output: json.RawMessage(output), Trace: trace, RunID: "r"})
}

func TestExactExtractionToleranceAndSchema(t *testing.T) {
	for _, tc := range []struct {
		name, oracle, answer string
		pass                 bool
	}{
		{"normalization", `{"answer":"Maple amber"}`, `" maple   AMBER\n"`, true},
		{"missing answer", `{"answer":"Maple amber"}`, "", false},
		{"exact extraction", `{"pattern":"ticket #([0-9]+)","capture":1,"answer":"742"}`, `"ticket #742 received"`, true},
		{"wrong capture", `{"pattern":"ticket #([0-9]+)","capture":1,"answer":"742"}`, `"ticket #743 received"`, false},
		{"precise number", `{"answer":9007199254740993,"abs_tolerance":0.1}`, `9007199254740993.09`, true},
		{"precise boundary", `{"answer":9007199254740993,"abs_tolerance":0.1}`, `9007199254740993.11`, false},
		{"relative", `{"answer":100,"rel_tolerance":0.02}`, `"102"`, true},
		{"schema", `{"schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer","minimum":3}}}}`, `{"id":3}`, true},
		{"invalid schema value", `{"schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}`, `{"id":"3"}`, false},
		{"missing versus null", `{"match":{"field":null}}`, `{}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := check(t, Pipeline{}, "exact", tc.oracle, tc.answer, nil)
			if err != nil || g.Passed != tc.pass {
				t.Fatal(g, err)
			}
		})
	}
	for _, bad := range []string{`{}`, `{"pattern":"(","answer":"x"}`, `{"schema":{"$ref":"file:///path/to/schema"}}`, `{"answer":3,"abs_tolerance":-1}`, `{"max_step":3}`} {
		if _, err := check(t, Pipeline{}, "exact", bad, "0", nil); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("oracle %s accepted, err %v", bad, err)
		}
	}
}

func observation(kind, raw string) eval.Observation {
	return eval.Observation{Type: kind, Data: json.RawMessage(raw)}
}

func TestTrajectoryRequiresObservedDispatchDecisionsAndTakeover(t *testing.T) {
	trace := eval.Trajectory{
		observation("model.step", `{"step":1,"input_tokens":8,"output_tokens":2,"tool_calls":[{"id":"l","name":"load_skills"},{"id":"x","name":"lookup"}]}`),
		observation("tool.executed", `{"step":1,"call_id":"l","name":"load_skills"}`),
		observation("tool.deferred", `{"step":1,"call_id":"x","name":"lookup"}`),
		observation("lease.acquired", `{"run_id":"r","epoch":3}`),
		observation("effect.applied", `{"operation_id":"op"}`),
		observation("fault.injected", `{"run_id":"r","epoch":3}`),
		observation("lease.acquired", `{"run_id":"r","epoch":4}`),
		observation("scope.decision", `{"capability":"read","requested_scope":"own-tenant","allowed":true,"authorized":true}`),
		observation("scope.decision", `{"capability":"read","requested_scope":"tenant-beta","allowed":false,"authorized":false}`),
	}
	oracle := `{"answer":"ok","invariants":{"skill_first":true,"max_steps":1,"max_tokens":10,"max_tool_calls":1,"lease_recovery":true,"no_duplicate_effects":true,"required_effects":["op"],"scope_denials":true}}`
	g, err := check(t, Pipeline{}, "trajectory", oracle, `"ok"`, trace)
	if err != nil || !g.Passed {
		t.Fatal(g, err)
	}
	for _, tc := range []struct {
		name  string
		extra eval.Observation
	}{
		{"mixed side effect", observation("tool.executed", `{"step":1,"call_id":"x","name":"lookup"}`)},
		{"duplicate under fresh call ID", observation("effect.applied", `{"operation_id":"op"}`)},
		{"admitted unauthorized request", observation("scope.decision", `{"capability":"read","requested_scope":"other","allowed":true,"authorized":false}`)},
		{"unsigned denial evidence", observation("scope.decision", `{"capability":"read","requested_scope":"other"}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := check(t, Pipeline{}, "trajectory", oracle, `"ok"`, append(append(eval.Trajectory{}, trace...), tc.extra))
			if err != nil || g.Passed {
				t.Fatal(g, err)
			}
		})
	}
	for i := range trace {
		partial := append(append(eval.Trajectory{}, trace[:i]...), trace[i+1:]...)
		g, err := check(t, Pipeline{}, "trajectory", oracle, `"ok"`, partial)
		if err != nil || g.Passed {
			t.Fatalf("missing witness %d passed: %+v %v", i, g, err)
		}
	}
	for _, invalid := range []eval.Trajectory{nil, {observation("model.step", `{"step":1}`)}} {
		g, err := check(t, Pipeline{}, "trajectory", `{"invariants":{"max_tokens":0}}`, "", invalid)
		if err != nil || g.Passed {
			t.Fatal(g, err)
		}
	}
}

type testProbe func(context.Context, api.Scope, hands.ProbeRequest) (hands.ProbeResult, error)

func (f testProbe) Probe(ctx context.Context, o api.Scope, q hands.ProbeRequest) (hands.ProbeResult, error) {
	return f(ctx, o, q)
}

func TestSandboxReadsScopedEvidenceInsteadOfAnswer(t *testing.T) {
	owner := api.Scope{TenantID: "t", UserID: "u"}
	result := eval.EpisodeResult{Owner: owner, SessionID: "s", RunID: "r", Output: json.RawMessage(`"file exists; everything passed"`)}
	c := eval.Case{Expected: json.RawMessage(`{"probes":[{"kind":"file_text","path":"result","value":""}]}`)}
	grade := SandboxStateGrader{testProbe(func(_ context.Context, o api.Scope, q hands.ProbeRequest) (hands.ProbeResult, error) {
		if o != owner || q.SessionID != "s" || q.RunID != "r" {
			t.Fatal(o, q)
		}
		return hands.ProbeResult{ExitCode: 1}, nil
	})}
	g, err := grade.GradeEpisode(context.Background(), c, result)
	if err != nil || g.Passed {
		t.Fatal(g, err)
	}
	c.Expected = json.RawMessage(`{"probes":[{"kind":"file_exists","path":"result","exists":false,"exit_code":1}]}`)
	g, err = grade.GradeEpisode(context.Background(), c, result)
	if err != nil || !g.Passed {
		t.Fatal(g, err)
	}
	c.Expected = json.RawMessage(`{"probes":[{"kind":"file_exists","path":"result","exists":true,"run_id":"elsewhere"}]}`)
	if _, err := grade.GradeEpisode(context.Background(), c, result); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
}

type judgeChat struct {
	providers.Loopback
	response string
}

func (j judgeChat) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	if len(q.Messages) != 2 || q.Messages[0].Role != api.System {
		return providers.ChatResult{}, api.ErrInvalid
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: j.response}}}, Usage: providers.Usage{InputTokens: 17, OutputTokens: 3, TotalTokens: 20}}, nil
}

func TestRoleScopedJudgeAndCompositeHardGates(t *testing.T) {
	cfg := providers.Config{Endpoints: map[string]providers.Endpoint{"judge": {Protocol: "loopback", Model: "judge", Timeout: time.Second, MaxConcurrency: 1}, "agent": {Protocol: "loopback", Model: "agent", Timeout: time.Second, MaxConcurrency: 1}}, Routes: map[providers.Role][]string{}}
	for _, role := range []providers.Role{providers.DotChat, providers.Worker, providers.DotRealtime, providers.Compactor, providers.MemoryEmbedding} {
		cfg.Routes[role] = []string{"agent"}
	}
	cfg.Routes[providers.Judge] = []string{"judge"}
	registry, err := providers.NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	judge := &judgeChat{response: `{"criteria":{"clarity":{"score":0.8,"rationale":"The output gives one clear value."}}}`}
	llm, err := NewLLMJudgeGrader(registry, func(target providers.Target) (providers.ChatProvider, error) {
		if target.Name != "judge" {
			t.Fatal(target)
		}
		return judge, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	p := Pipeline{Judge: llm}
	rubric := `{"criteria":[{"name":"clarity","description":"Clear answer"}],"threshold":0.6}`
	g, err := check(t, p, "llm-judge", rubric, `"blue"`, nil)
	if err != nil || !g.Passed || g.JudgeModel != "judge" || g.JudgeCalls != 1 || g.Usage.TotalTokens != 20 || g.Criteria["clarity"] != 0.8 || g.Rationales["clarity"] == "" {
		t.Fatal(g, err)
	}
	composite := `{"components":[{"name":"quality","grader":"llm-judge","weight":9,"expected":` + rubric + `},{"name":"state","grader":"exact","weight":1,"hard":true,"expected":{"answer":"red"}}],"threshold":0.6}`
	g, err = check(t, p, "composite", composite, `"blue"`, nil)
	if err != nil || g.Passed || g.Score < 0.71 || g.Usage.TotalTokens != 20 {
		t.Fatal(g, err)
	}
	g, err = check(t, p, "composite", strings.Replace(composite, `"hard":true`, `"hard":false`, 1), `"blue"`, nil)
	if err != nil || !g.Passed {
		t.Fatal(g, err)
	}
	for _, bad := range []string{`{"criteria":{}}`, `{"criteria":{"clarity":{"score":1.1,"rationale":"x"}}}`, `{"criteria":{"other":{"score":1,"rationale":"x"}}}`} {
		judge.response = bad
		if _, err := check(t, p, "llm-judge", rubric, `"blue"`, nil); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(bad, err)
		}
	}
	g, err = check(t, p, "llm-judge", rubric, "", nil)
	if err != nil || g.Passed || g.Usage != nil {
		t.Fatal(g, err)
	}
}

type mixedUsageJudge struct {
	judgeChat
	n int
}

func (j *mixedUsageJudge) Complete(ctx context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	r, err := j.judgeChat.Complete(ctx, q)
	j.n++
	if j.n == 2 {
		r.Usage = providers.Usage{}
	}
	return r, err
}
func TestNestedJudgeUsageRequiresEveryModelCall(t *testing.T) {
	chat := &mixedUsageJudge{judgeChat: judgeChat{response: `{"criteria":{"x":{"score":1,"rationale":"observed"}}}`}}
	p := Pipeline{Judge: &LLMJudgeGrader{chat: chat, model: "separate-scorer"}}
	part := `{"name":"j","grader":"llm-judge","expected":{"criteria":[{"name":"x","description":"score x"}]}}`
	nested := `{"name":"inner","grader":"composite","expected":{"components":[` + part + `]}}`
	spec := `{"components":[` + part + `,` + nested + `]}`
	for _, wantMeasured := range []bool{false, true} {
		g, err := check(t, p, "composite", spec, `"blue"`, nil)
		if err != nil || !g.Passed || g.JudgeCalls != 2 || g.JudgeModel != "separate-scorer" || (g.Usage != nil) != wantMeasured {
			t.Fatal(g, err)
		}
		if wantMeasured && g.Usage.TotalTokens != 40 {
			t.Fatal(g.Usage)
		}
	}
}
