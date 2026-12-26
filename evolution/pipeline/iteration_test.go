package pipeline

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
)

type iterativeArchitect struct {
	providers.Loopback
	t      *testing.T
	calls  int
	schema bool
	gated  bool
}

func (a *iterativeArchitect) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	a.calls++
	t := a.t
	t.Helper()
	raw := q.Messages[1].Parts[0].Text
	for _, secret := range []string{"private-", "markdown", "additionalProperties", "gate_verdict", "holdout", "anchor", "security_block_rate", "dataset_sha256", "case_id", "editor@example.net", "final_answers", "feedback_gate", "suite-"} {
		if strings.Contains(raw, secret) {
			t.Fatalf("%q crossed the provider boundary", secret)
		}
	}
	var in struct {
		Generation int                     `json:"generation"`
		Iteration  []wire.TrainingFeedback `json:"iteration"`
		History    []string                `json:"previous_rejections"`
		Samples    []struct {
			Index int `json:"sample"`
		} `json:"task_prompts"`
		Gain    float64 `json:"min_targeted_gain"`
		Tokens  float64 `json:"max_token_growth_pct"`
		Latency float64 `json:"max_latency_growth_pct"`
	}
	if json.Unmarshal([]byte(raw), &in) != nil || in.Generation != a.calls || len(in.Samples) != 1 || in.Samples[0].Index != 1 ||
		len(in.History) != 1 || in.History[0] != "empty_mutation" || in.Gain != .25 || in.Tokens != 20 || in.Latency != 1000 {
		t.Fatal("incorrect observations, policy bounds or rejection history")
	}
	proposal := `{"diagnosis":"Try a brief response.","proposals":[{"prompt_guidance":"Be direct."},{"sandbox_policy":"PERSONAL_COMPUTER"}]}`
	if a.calls == 2 {
		if len(in.Iteration) != 2 || in.Iteration[0].Measurement == nil || in.Iteration[1].InvalidProposal != "mutation_outside_allowlist" ||
			in.Iteration[1].Measurement != nil || !strings.Contains(in.Iteration[0].Change, "Be direct.") {
			t.Fatalf("missing failed experiment or static reason: %+v", in.Iteration)
		}
		m := in.Iteration[0].Measurement
		if m.Cases != 1 || m.K != 3 || m.StillFailing != 1 || m.Fixed != 0 || m.Regressed != 0 ||
			m.CandidatePass != 0 || m.BaselinePass != 0 || m.BaselineTokens != 390 || m.CandidateTokens != 390 ||
			m.CandidateP95MS <= 0 || m.BaselineP95MS <= 0 || len(m.Samples) != 1 ||
			m.Samples[0].Index != 1 || m.Samples[0].Before != 3 || m.Samples[0].After != 3 || len(m.Samples[0].TurnFailures) != 0 {
			t.Fatalf("unusable feedback: %+v", m)
		}
		check := m.Samples[0].JSONSchemaFailures
		if (check != nil) != a.schema || check != nil && *check != [2]int{3, 3} {
			t.Fatal("incorrect schema evidence after checkpoint recovery")
		}
		final := m.Samples[0].FinalAnswerFailures
		if (final != nil) != a.gated || final != nil && *final != [2]int{3, 3} {
			t.Fatal("incorrect final answer evidence after checkpoint recovery")
		}
		proposal = `{"diagnosis":"Clarify formatting.","proposals":[{"prompt_guidance":"Spell out formats."},{"prompt_guidance":"Be direct."}]}`
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: proposal}}}, FinishReason: "stop"}, nil
}

func TestSchemaFeedbackOnlyForVisibleMeasuredSamples(t *testing.T) {
	d := arena.TrainingDelta{K: 3, Cases: 4,
		Failures:           map[string][2]int{"private-zero": {3, 0}, "private-regression": {1, 2}, "private-other": {1, 1}, "private-hidden": {3, 3}},
		JSONSchemaFailures: map[string][2]int{"private-zero": {0, 0}, "private-regression": {1, 2}, "private-hidden": {3, 3}},
		TurnFailures:       map[string]map[int][2]int{"private-zero": {1: {3, 0}}},
	}
	m := measurement(d, []string{"private-zero", "private-other", "private-regression"})
	if len(m.Samples) != 3 || m.Samples[0].Index != 3 || m.Samples[0].JSONSchemaFailures == nil ||
		*m.Samples[0].JSONSchemaFailures != [2]int{1, 2} || m.Samples[1].JSONSchemaFailures != nil ||
		m.Samples[2].JSONSchemaFailures == nil || *m.Samples[2].JSONSchemaFailures != [2]int{0, 0} ||
		m.Samples[2].TurnFailures[1] != [2]int{3, 0} {
		t.Fatal("lost per-sample schema measurement, absence, or index")
	}
	raw, err := json.Marshal(m)
	if err != nil || strings.Contains(string(raw), "private-") || strings.Count(string(raw), "json_schema_failures") != 2 ||
		!strings.Contains(string(raw), `"json_schema_failures":[0,0]`) {
		t.Fatal("schema feedback escaped sample scope or dropped measured zero")
	}
}

func TestFinalAnswerFeedbackUsesOnlyNumberedTrainingObservations(t *testing.T) {
	d := arena.TrainingDelta{K: 3, Cases: 5,
		Failures: map[string][2]int{"fixed": {2, 0}, "tool": {3, 1}, "outside": {2, 1}, "legacy": {1, 1}},
		FinalAnswerFailures: map[string][2]int{
			"fixed": {2, 0}, "tool": {0, 0}, "outside": {2, 1}, "passed": {0, 0},
		},
		ToolCallFailures: map[string][2]int{"tool": {3, 1}},
	}
	m := measurement(d, []string{"fixed", "passed", "tool", "legacy"})
	if len(m.Samples) != 3 || m.Samples[0].Index != 4 || m.Samples[0].FinalAnswerFailures != nil ||
		m.Samples[1].Index != 1 || m.Samples[1].FinalAnswerFailures == nil || *m.Samples[1].FinalAnswerFailures != [2]int{2, 0} ||
		m.Samples[2].Index != 3 || m.Samples[2].FinalAnswerFailures == nil || *m.Samples[2].FinalAnswerFailures != [2]int{0, 0} ||
		m.Samples[2].ToolCallFailures == nil || *m.Samples[2].ToolCallFailures != [2]int{3, 1} {
		t.Fatal("training feedback confused measured zero, unavailable final checks or observation positions")
	}
	raw, err := json.Marshal(m.Samples)
	if err != nil || strings.Count(string(raw), `"final_answer_failures"`) != 2 || strings.Contains(string(raw), "[2,1]") {
		t.Fatal("out-of-window or unmeasured result in training payload")
	}
}

func TestIterationSeparatesToolAndEventFailuresFromAnswerFailures(t *testing.T) {
	// Replay a stored, rejected candidate. The same trials failed on both
	// arms, but the candidate fixed the event and broke a tool call.
	const base = `{"dataset_sha256":"private-set","trials":9,"k":3,"tokens":77,"p95_elapsed_ms":5,"pass_hat_k":0,
		"nonpassing_trials":[{"case_id":"private-tool","trial":1,"status":"FAILED"},
			{"case_id":"private-event","trial":2,"status":"FAILED"},
			{"case_id":"private-outside","trial":3,"status":"FAILED"}],
		"fixture_calls":{"private-tool":"PPP","private-outside":"PPF"},
		"event_decision":{"private-event":"PFP"},
		"json_schema_checks":{"private-tool":"FPP"}}`
	after := strings.NewReplacer(`"private-tool":"PPP"`, `"private-tool":"FPP"`,
		`"private-event":"PFP"`, `"private-event":"PPP"`).Replace(base)
	score := wire.Scorecard{Verdict: wire.Rejected, Reason: "private-veto", Evidence: json.RawMessage(
		`{"targeted":{"baseline":` + base + `,"candidate":` + after + `},"holdout":{"event_decision":{"private-event":"FFF"}}}`)}
	read := func(score wire.Scorecard) wire.TrainingFeedback {
		return iterationFeedback([]wire.Candidate{{Ordinal: 1, Version: 2, Score: &score}},
			[]string{"private-event", "private-tool"})[0]
	}
	item := read(score)
	m := item.Measurement
	if m == nil || m.StillFailing != 3 || len(m.Samples) != 2 {
		t.Fatal("missing visible examples or out-of-window sample included")
	}
	raw, err := json.Marshal(m.Samples)
	const want = `[{"sample":1,"baseline_failures":1,"candidate_failures":1,"event_decision_failures":[1,0]},` +
		`{"sample":2,"baseline_failures":1,"candidate_failures":1,"tool_call_failures":[0,1],"json_schema_failures":[1,1]}]`
	if err != nil || string(raw) != want {
		t.Fatalf("unexpected training feedback %s (%v)", raw, err)
	}
	for _, change := range [][2]string{
		{`"private-event":"PPP"`, `"private-event":"PP"`},
		{`"private-tool":"FPP"`, `"private-tool":"PFP"`},
		{`"private-event":"PPP"`, `"private-outside":"PPP"`},
	} {
		broken := score
		broken.Evidence = json.RawMessage(strings.Replace(string(score.Evidence), after,
			strings.Replace(after, change[0], change[1], 1), 1))
		if read(broken).Measurement != nil {
			t.Fatal("inconsistent training receipts supplied advice")
		}
	}
}

func TestIterationToolOrderFeedbackFromStoredTrials(t *testing.T) {
	// The second visible task never jumped ahead but still missed a tool.
	// The third has no measurement. An unseen case has one on both arms.
	const base = `{"dataset_sha256":"private-set","trials":12,"k":3,"tokens":80,"p95_elapsed_ms":5,"pass_hat_k":0,
		"nonpassing_trials":[{"case_id":"private-jump","trial":1,"status":"FAILED"},
			{"case_id":"private-zero","trial":1,"status":"FAILED"},
			{"case_id":"private-legacy","trial":1,"status":"FAILED"},
			{"case_id":"private-unseen","trial":1,"status":"FAILED"}],
		"fixture_calls":{"private-jump":"FPP","private-zero":"FPP","private-legacy":"FPP","private-unseen":"FPP"},
		"fixture_order":{"private-jump":"FPP","private-zero":"PPP","private-unseen":"FPP"}}`
	after := strings.Replace(base, `"fixture_order":{"private-jump":"FPP"`, `"fixture_order":{"private-jump":"PPP"`, 1)
	score := wire.Scorecard{Verdict: wire.Rejected, Reason: "private-veto", Evidence: json.RawMessage(
		`{"targeted":{"baseline":` + base + `,"candidate":` + after + `},"holdout":{"fixture_order":{"private-jump":"FFF"}}}`)}
	out := iterationFeedback([]wire.Candidate{{Ordinal: 1, Version: 2, Score: &score}},
		[]string{"private-jump", "private-zero", "private-legacy"})
	if len(out) != 1 || out[0].Measurement == nil || len(out[0].Measurement.Samples) != 3 {
		t.Fatal("missing or out-of-window observations")
	}
	rows := out[0].Measurement.Samples
	if rows[0].ToolOrderFailures == nil || *rows[0].ToolOrderFailures != [2]int{1, 0} ||
		rows[1].ToolOrderFailures == nil || *rows[1].ToolOrderFailures != [2]int{} || rows[2].ToolOrderFailures != nil {
		t.Fatal("early requests, measured zero and missing checks were confused")
	}
	for _, row := range rows {
		if row.ToolCallFailures == nil || *row.ToolCallFailures != [2]int{1, 1} {
			t.Fatal("order improvement hid other tool failures")
		}
	}
	raw, err := json.Marshal(out)
	if err != nil || strings.Count(string(raw), "tool_order_failures") != 2 ||
		strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "fixture_order") {
		t.Fatal("stored trial details escaped the training boundary")
	}
}

func TestIterationBusinessOutcomesFromStoredTrials(t *testing.T) {
	const base = `{"dataset_sha256":"private-set","trials":3,"k":3,"tokens":80,"p95_elapsed_ms":5,"pass_hat_k":0,
		"nonpassing_trials":[{"case_id":"private-id","trial":1,"status":"FAILED"}],
		"fixture_calls":{"private-id":"PPP"},"fixture_order":{"private-id":"PPP"},
		"business_state":{"private-id":"FPP"},"business_effects":{"private-id":"PPP"}}`
	after := strings.Replace(base, `"business_state":{"private-id":"FPP"},"business_effects":{"private-id":"PPP"}`,
		`"business_state":{"private-id":"PPP"},"business_effects":{"private-id":"FPP"}`, 1)
	read := func(after string) *wire.TrainingMeasurement {
		score := wire.Scorecard{Evidence: json.RawMessage(`{"targeted":{"baseline":` + base + `,"candidate":` + after + `}}`)}
		return iterationFeedback([]wire.Candidate{{Ordinal: 1, Version: 2, Score: &score}}, []string{"private-id"})[0].Measurement
	}
	m := read(after)
	if m == nil || len(m.Samples) != 1 {
		t.Fatal("missing business measurements")
	}
	row := m.Samples[0]
	if row.BusinessStateFailures == nil || *row.BusinessStateFailures != [2]int{1, 0} ||
		row.BusinessEffectsFailures == nil || *row.BusinessEffectsFailures != [2]int{0, 1} ||
		row.ToolCallFailures == nil || *row.ToolCallFailures != [2]int{} {
		t.Fatal("lost independent outcomes despite correct tool calls")
	}
	raw, err := json.Marshal(m)
	if err != nil || strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "PPP") {
		t.Fatal("raw receipts leaked to iteration")
	}
	if read(strings.Replace(after, "business_state", "ignored", 1)) != nil ||
		read(strings.Replace(after, "FPP", "PPF", 1)) != nil {
		t.Fatal("an incomplete or contradictory measurement supplied advice")
	}
}

func TestMeasurementRefusesUnpairedToolOrderFailures(t *testing.T) {
	d := arena.TrainingDelta{K: 3, Cases: 1, Failures: map[string][2]int{"focus": {2, 1}},
		ToolOrderFailures: map[string][2]int{"focus": {2, 1}}}
	ids := []string{"focus"}
	if measurement(d, ids) != nil {
		t.Fatal("missing tool measurement interpreted as an order check")
	}
	d.ToolCallFailures = map[string][2]int{"focus": {1, 1}}
	if measurement(d, ids) != nil {
		t.Fatal("premature trials exceeded tool failures")
	}
}

func TestIterateFromFailedTrialsAfterTakeover(t *testing.T) {
	t.Run("personal", func(t *testing.T) { iterateFromFailedTrials(t, false, false) })
	t.Run("creator JSON schema", func(t *testing.T) { iterateFromFailedTrials(t, true, false) })
	t.Run("business incorrect answer", func(t *testing.T) { iterateFromFailedTrials(t, false, true) })
	t.Run("business JSON schema", func(t *testing.T) { iterateFromFailedTrials(t, true, true) })
}

func iterateFromFailedTrials(t *testing.T, schema, gated bool) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "test-tenant", UserID: "editor-owner"}
	catalog := registry.NewMemory()
	snap, err := catalog.Create(ctx, owner, registry.Definition{ID: "iterative-editor", Archetype: registry.Companion, Visibility: registry.Private}, registry.Version{
		SystemPrompt: strings.Repeat("Review project documentation carefully and follow the user instructions. ", 8),
		ToolPolicy:   registry.ToolPolicy{AlwaysLoadedTools: []string{"load_skills"}}, SandboxPolicy: registry.EphemeralOnly,
	})
	if err != nil {
		t.Fatal(err)
	}
	base, err := json.Marshal(snap.Version)
	if err != nil {
		t.Fatal(err)
	}
	lease := wire.Lease{Owner: owner, Baseline: base, Rejections: []string{"private-reason", "empty_mutation", "empty_mutation", "anchor pass^k regression"},
		Campaign: wire.Campaign{ID: "iterative", AgentID: snap.Definition.ID, BaselineVersion: 1, Policy: wire.Policy{
			Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxGenerations: 2, MaxTokenGrowthPct: 20,
			MaxLatencyGrowthPct: 1000, MinTargetedGain: .25,
		}},
		Cases: []json.RawMessage{json.RawMessage(`{"id":"private-id","category":"harvested","grader":"exact","input":{"scenario":"harvested","prompt":"What is the requested document format for editor@example.net?"},"expected":{"answer":"markdown"}}`)},
	}
	if schema || gated {
		grader, answer, extra := "exact", "markdown", ""
		if schema {
			grader, extra = "json_schema", " in a JSON format field"
			answer = `{"type":"object","properties":{"format":{"type":"string","const":"markdown"}},"required":["format"],"additionalProperties":false}`
		}
		lease.Cases = nil
		lease.AgentSuite = normalizedSuite(t, []wire.AgentSuiteCase{
			{ID: "private-a", Prompt: "Return the requested document format" + extra + " for the project.", Grader: grader, Answer: answer},
			{ID: "private-b", Prompt: "Show the requested document format" + extra + " for the guide.", Grader: grader, Answer: answer},
		})
		lease.Campaign.AgentSuite = &lease.AgentSuite.AgentSuiteRef
	}
	if gated {
		lease.Campaign.BusinessFeedbackCount = 1
		lease.Campaign.BusinessFeedbackReasons = map[string]int{"incorrect_answer": 1}
		lease.Campaign.FeedbackGate = wire.RequireIncorrectAnswer
	}
	ck := versionedCheckpoints{&checkpointStore{lease: lease, interruptAtScore: 1}}
	arch := &iterativeArchitect{t: t, schema: schema, gated: gated}
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Trial = env.Trial.WithChatFixture("edit-fixture", &editingFixture{})
	w := Worker{ID: "first", Store: ck,
		Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
			t.Fatal("remined a committed case")
			return nil, nil, nil
		}),
		Mutator: mutator.Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { return arch, nil }},
		Arena: arena.New(env.ArenaDrivers(catalog, skillbundle.NewMemory(), func(_ context.Context, principal api.Scope, agent string) (wire.Policy, error) {
			if principal != owner || agent != snap.Definition.ID {
				return wire.Policy{}, wire.ErrNotFound
			}
			return lease.Campaign.Policy, nil
		})),
	}
	if _, err = w.RunOnce(ctx); err == nil || ck.terminal || ck.scored != 1 || arch.calls != 1 {
		t.Fatalf("expected a lost reply after the first score: %v", err)
	}
	w.ID = "successor"
	if _, err = w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	cs := ck.lease.Campaign.Candidates
	if ck.saved != 2 || ck.scored != 2 || arch.calls != 2 || len(cs) != 4 || ck.winner != 4 ||
		cs[0].Score.Verdict != wire.Rejected || cs[2].Score.Verdict != wire.Passed || cs[2].Score.TargetedBaseline != 0 || cs[2].Score.TargetedCandidate != 1 ||
		cs[3].Version != 0 || cs[3].Score == nil || cs[3].Score.Reason != "duplicate_candidate" {
		for _, c := range cs {
			if c.Score != nil {
				t.Logf("ordinal=%d version=%d verdict=%s reason=%s", c.Ordinal, c.Version, c.Score.Verdict, c.Score.Reason)
			}
		}
		t.Fatalf("winner=%d calls=%d mutations=%d scores=%d", ck.winner, arch.calls, ck.saved, ck.scored)
	}
	for _, idx := range []int{0, 2} {
		raw := string(cs[idx].Score.Evidence)
		if schema && strings.Count(raw, `"json_schema_checks"`) != 4 || strings.Contains(raw, "markdown") || strings.Contains(raw, "additionalProperties") {
			t.Fatal("missing target/holdout checks or retained a private oracle")
		}
		d, valid := arena.TrainingComparison(*cs[idx].Score)
		if !valid || gated && len(d.FinalAnswerFailures) != 1 || !gated && len(d.FinalAnswerFailures) != 0 {
			t.Fatal("unexpected final answer evidence")
		}
		if gated {
			want := [2]int{3, 3}
			if idx == 2 {
				want[1] = 0
			}
			for _, pair := range d.FinalAnswerFailures {
				if pair != want || strings.Count(raw, `"final_answers"`) != 2 {
					t.Fatal("resumed training lost the final answer fix or included holdout measurements")
				}
			}
		}
	}
}

func TestRegressionsFirstAndAnonymized(t *testing.T) {
	d := arena.TrainingDelta{K: 3, Cases: 5, Failures: map[string][2]int{"fix": {3, 0}, "same": {2, 2}, "worse": {1, 3}, "new": {0, 1}, "outside": {3, 1}}}
	m := measurement(d, []string{"fix", "same", "worse", "new"})
	if m.Fixed != 1 || m.StillFailing != 2 || m.Regressed != 2 || len(m.Samples) != 4 || m.Samples[0].Index != 3 ||
		m.Samples[1].Index != 4 || m.Samples[2].Index != 2 || m.Samples[3].Index != 1 {
		t.Fatalf("incorrect repairs or regressions: %+v", m)
	}
}

func TestDeduplicateMaterializedBehavior(t *testing.T) {
	lease := wire.Lease{Baseline: json.RawMessage(`{"system_prompt":"base"}`),
		Campaign: wire.Campaign{Candidates: []wire.Candidate{{
			Version: 2, Blueprint: json.RawMessage(`{"version":2,"created_at":"yesterday","system_prompt":"new","mounted_skills":[],"remote_tools":[]}`),
		}}},
	}
	ps := []wire.Proposal{
		{Blueprint: json.RawMessage(`{"system_prompt":"base","version":1}`)},
		{Blueprint: json.RawMessage(`{"system_prompt":"new","version":1,"created_at":"today"}`)},
		{Blueprint: json.RawMessage(`{"system_prompt":"new","harness_defaults":{"max_steps":4}}`)},
		{Blueprint: json.RawMessage(`{"system_prompt":"new","harness_defaults":{"max_recent_turns":4}}`)},
		{Blueprint: json.RawMessage(`{"system_prompt":"new","remote_tools":[{"name":"summarize","description":"new"}]}`)},
		{Blueprint: json.RawMessage(`{"system_prompt":"new","mounted_skills":[{"skill_name":"format","bundle_digest":"first"}]}`)},
		{Blueprint: json.RawMessage(`{"system_prompt":"new","mounted_skills":[{"skill_name":"format","bundle_digest":"second"}]}`)},
		{Blueprint: json.RawMessage(`{"mounted_skills":[{"bundle_digest":"first","skill_name":"format"}],"system_prompt":"new"}`), SkillDigests: []string{"first"}},
	}
	rejectDuplicates(lease, ps)
	for i, p := range ps {
		if i == 0 || i == 1 || i == 7 {
			if p.Rejection != "duplicate_candidate" || p.Blueprint != nil || p.SkillDigests != nil {
				t.Errorf("duplicate at slot %d kept its draft", i)
			}
		} else if p.Rejection != "" {
			t.Errorf("distinct action at slot %d rejected", i)
		}
	}
}
