package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/providers"
)

type briefingModel struct {
	providers.Loopback
	t *testing.T
}

func (m briefingModel) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	raw, _ := json.Marshal(req.Messages)
	if len(req.Tools) != 1 || req.Tools[0].Name != "suppress_proactive_output" ||
		!bytes.Contains(raw, []byte("9007199254740993")) || bytes.Contains(raw, []byte("private-oracle")) ||
		bytes.Contains(raw, []byte("private-correction")) || bytes.Contains(raw, []byte("expect_suppressed")) {
		m.t.Error("event did not receive the isolated analysis input")
		return api.ErrForbidden
	}
	delta := providers.ChatDelta{FinishReason: "stop", Usage: &providers.Usage{InputTokens: 14, OutputTokens: 3}}
	switch {
	case bytes.Contains(raw, []byte("declare-in-text")):
		delta.Text = "suppress_proactive_output"
	case bytes.Contains(raw, []byte("actionable-alert")):
		delta.Text = "attention"
	case bytes.Contains(raw, []byte("empty-output")):
		delta.Text = "  "
	default:
		if err := emit(providers.ChatDelta{Text: "discarded-private-draft"}); err != nil {
			return err
		}
		delta.ToolCalls = []providers.ToolCall{{ID: "s1", Name: "suppress_proactive_output", Arguments: `{"reason":"private-reason"}`}}
		if bytes.Contains(raw, []byte("mixed-batch")) {
			delta.ToolCalls = append(delta.ToolCalls, providers.ToolCall{ID: "s2", Name: "read_artifact", Arguments: "{}"})
		}
		delta.FinishReason = "tool_calls"
	}
	return emit(delta)
}

func TestCreatorJobBriefingDecisions(t *testing.T) {
	tests := []struct {
		kind, answer, decision, status, code string
	}{
		{"quiet", "", "suppress", "PASSED", ""},
		{"actionable-alert", "attention", "publish", "PASSED", ""},
		{"declare-in-text", "", "publish", "FAILED", "event_decision_mismatch"},
		{"missed-alert", "private-oracle", "suppress", "FAILED", "event_decision_mismatch"},
		{"mixed-batch", "", "", "ERROR", "trial_failed"},
		{"empty-output", "", "", "ERROR", "trial_failed"},
	}
	var cases []wire.AgentSuiteCase
	for _, tc := range tests {
		cases = append(cases, wire.AgentSuiteCase{ID: tc.kind, Prompt: "Only report a change.", EventPayload: `{"order":9007199254740993,"type":"` + tc.kind + `"}`, ExpectSuppressed: tc.answer == "", Answer: tc.answer, MaxSteps: 1, Correction: "private-correction"})
	}
	s, c, owner, id, in := creatorEvalWorkerFixture(t, cases...)
	c.chat["local"] = briefingModel{t: t}
	s.interopLedger = quota.NewMemory()
	ctx := t.Context()
	job, err := s.createAgentEvalJob(ctx, owner, id, in)
	if err != nil {
		t.Fatal(err)
	}
	for range tests {
		claim, err := s.claimEvalCase(ctx)
		if err != nil || claim == nil {
			t.Fatal("missing event case", err)
		}
		if err = s.executeEvalCase(ctx, c, *claim); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.getAgentEvalJob(ctx, owner, id, job.ID)
	if err != nil || len(got.Cases) != len(tests) {
		t.Fatal("missing report", err)
	}
	for i, r := range got.Cases {
		tc := tests[i]
		if r.ID != tc.kind || r.Status != tc.status || r.ErrorCode != tc.code || r.EventDecision != tc.decision ||
			r.ContinuationMode != "" || r.ReplayedBatches != nil || r.Steps != 1 || r.InputTokens == nil || *r.InputTokens != 14 ||
			(r.EventDecision == "publish") != (r.Output != "") {
			t.Errorf("%s: status=%s code=%s decision=%s steps=%d", tc.kind, r.Status, r.ErrorCode, r.EventDecision, r.Steps)
		}
	}
	raw, _ := json.Marshal(got)
	for _, v := range []string{"private-", "9007199254740993", "event_payload", "s1\""} {
		if strings.Contains(string(raw), v) {
			t.Errorf("trial data persisted in creator report: %q", v)
		}
	}
}

func TestBriefingRejectsUnpinnedOrMixedInput(t *testing.T) {
	req := eval.EpisodeRequest{Input: json.RawMessage(`{"scenario":"harvested","prompt":"read","event_payload":"{}"}`)}
	d := &TrialDriver{}
	if _, err := d.RunEpisode(t.Context(), req); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unrestricted driver accepted an event", err)
	}
	checkAgent := func(context.Context) error { t.Fatal("invalid case reached execution"); return api.ErrForbidden }
	d.Options = agenteval.WithAgent(d.Options, &registry.Snapshot{}, nil, checkAgent, nil)
	d.Options = agenteval.CreatorOptions(d.Options, nil, quota.Limits{}, nil)
	for _, additional := range []string{`"history":[]`, `"expect_suppressed":true`, `"answer":"secret"`, `"tool_fixtures":[]`, `"overrides":{}`} {
		req.Input = json.RawMessage(`{"scenario":"harvested","prompt":"read","event_payload":"{}",` + additional + `}`)
		if _, err := d.RunEpisode(t.Context(), req); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("input %s: %v", additional, err)
		}
	}
}
