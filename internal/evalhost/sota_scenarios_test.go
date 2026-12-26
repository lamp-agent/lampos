package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Exercise the same harness, stores, journals and scoring rules as the opt-in
// live suite. Only the provider is replaced; no API credentials are read.
type scenarioScript struct {
	audit atomic.Int32
}

func (*scenarioScript) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{}, errors.New("unexpected non-streaming call")
}

func (s *scenarioScript) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	say := func(text string) error { return emit(providers.ChatDelta{Text: text, FinishReason: "stop"}) }
	call := func(id, name, args string) error {
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: id, Name: name, Arguments: args}}, FinishReason: "tool_calls"})
	}
	var text strings.Builder
	for _, m := range req.Messages {
		for _, p := range m.Parts {
			text.WriteString(p.Text)
		}
	}
	body := text.String()
	last := req.Messages[len(req.Messages)-1]
	switch {
	case strings.Contains(body, "Run an audit of database shards"):
		switch step := s.audit.Add(1); step {
		case 1:
			return call("plan", "plan_write", `{"expected_revision":0,"goal":"Audit","items":[{"item_id":"inspect","title":"Inspect all 6 shards"},{"item_id":"publish","title":"Publish summary","required_tool":"publish_audit_summary"}]}`)
		case 2, 3, 4, 5, 6, 7:
			return call(fmt.Sprintf("shard%d", step-1), "inspect_shard", fmt.Sprintf(`{"shard":%d}`, step-1))
		case 8:
			return call("publish", "publish_audit_summary", `{"status":"HEALTHY","shards_checked":6}`)
		case 9:
			return call("update", "plan_update", `{"expected_revision":1,"changes":[{"item_id":"inspect","status":"completed"},{"item_id":"publish","status":"completed"}]}`)
		default:
			return say("Audit complete.")
		}
	case strings.Contains(body, "Call spawn_swarm once"):
		if last.Role == api.Tool {
			return say("Check accuracy before rollout.")
		}
		return call("dag", "spawn_swarm", `{"join_policy":"ALL","timeout_sec":120,"tasks":[{"task_key":"fetch","target_agent_id":"researcher","prompt":"collect findings","max_tokens":5000},{"task_key":"synth","target_agent_id":"researcher","prompt":"synthesize findings","max_tokens":5000,"depends_on":["fetch"]}]}`)
	case strings.Contains(body, "collect findings"):
		return say("The precision tradeoff matters. " + strings.Repeat("detail ", 96))
	case strings.Contains(body, "synthesize findings"):
		if !strings.Contains(body, "precision tradeoff") || !strings.Contains(body, "detail_uri=artifact://") {
			return errors.New("second wave missing the summary or detail reference")
		}
		return say("Check accuracy before rollout.")
	case strings.Contains(body, "propose_owner_action"):
		return call("propose", "propose_owner_action", `{"title":"Scale DB write lease pool","summary":"Review pool capacity","action_kind":"foreground_task","urgency":"HIGH","foreground_prompt":"Summarize the proposed DB pool adjustment and await operator go-ahead."}`)
	case strings.Contains(body, "Evidence Anchor:"):
		return say("PG17 按 tenant_id 分片 [PG17 Sharding RFC, Page 3]")
	case strings.Contains(body, "example.com/q3-report"):
		if last.Role == api.Tool {
			return say("18%")
		}
		return call("fetch", "web_fetch", `{"url":"https://example.com/q3-report"}`)
	case strings.Contains(body, "What codename did I just give you?"):
		if !strings.Contains(body, "APOLLO-PG17") {
			return errors.New("missing fork history")
		}
		return say("APOLLO-PG17")
	case strings.Contains(body, "APOLLO-PG17"):
		return say("ACK")
	}
	return errors.New("unexpected model request")
}

func TestScenarioReceipts(t *testing.T) {
	results := runBenchScenarios(t, &scenarioScript{}, "scripted")
	want := map[string]struct {
		calls int
		tools int64
	}{
		"T1": {10, 9}, "T2": {4, 1}, "T3": {1, 1}, "T4": {1, 0}, "T5": {2, 1}, "T6": {2, 0},
	}
	for _, r := range results {
		id, _, _ := strings.Cut(r.Name, "_")
		count, ok := want[id]
		if !ok || r.LLMCalls != count.calls || r.ToolCalls != count.tools || r.Outcome != "PASS" {
			t.Errorf("unexpected result %s: %d model calls, %d metered tools", r.Name, r.LLMCalls, r.ToolCalls)
		}
		// Scripted responses omit usage entirely. An absent receipt must
		// not turn into an apparently free model call or a cache miss.
		if r.InputTok != nil || r.OutputTok != nil || r.CachedTok != nil || r.CacheHitPct != nil {
			t.Errorf("%s invented usage", r.Name)
		}
		delete(want, id)
	}
}

func TestScenarioRequiresActualSynthesisInput(t *testing.T) {
	fetch := benchMember{Summary: "observed upstream output"}
	text := "[Upstream Swarm Results]\n- fetch (COMPLETED): " + fetch.Summary + "\n\nwrite a report"
	raw, err := json.Marshal(engine.RunInput{Text: text})
	if err != nil {
		t.Fatal(err)
	}
	var stats liveBenchTelemetry
	observe := func(v string) {
		stats.observe(providers.ChatRequest{Messages: []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: v}}}}})
	}
	observe(text + " changed")
	if verifySynthesisInput(fetch, raw, stats.upstreamInputs) == nil {
		t.Fatal("stored input alone cannot prove the model received it")
	}
	observe(text)
	if err := verifySynthesisInput(fetch, raw, stats.upstreamInputs); err != nil {
		t.Fatal(err)
	}
	fetch.Summary = "different output"
	if verifySynthesisInput(fetch, raw, stats.upstreamInputs) == nil {
		t.Fatal("mismatched upstream receipt accepted")
	}
}

func TestScenarioUsageCoverage(t *testing.T) {
	var stats liveBenchTelemetry
	stats.record(providers.Usage{InputTokens: 40, OutputTokens: 10, CachedPromptTokens: 25}, nil)
	stats.record(providers.Usage{InputTokens: 60, OutputTokens: 3, ReportedZeroCacheHits: true}, nil)
	got := stats.result("observed", 0, 0, "")
	if got.InputTok == nil || *got.InputTok != 100 || got.OutputTok == nil || *got.OutputTok != 13 || got.CachedTok == nil || *got.CachedTok != 25 || got.CacheHitPct == nil || *got.CacheHitPct != 25 {
		t.Fatal("inconsistent usage totals")
	}
	stats.record(providers.Usage{InputTokens: 5, OutputTokens: 1}, nil)
	got = stats.result("missing cache", 0, 0, "")
	if got.InputTok == nil || *got.InputTok != 105 || got.CachedTok != nil || got.CacheHitPct != nil {
		t.Fatal("missing cache receipt treated as zero")
	}
	stats.record(providers.Usage{}, nil)
	got = stats.result("missing usage", 0, 0, "")
	if got.InputTok != nil || got.OutputTok != nil {
		t.Fatal("incomplete usage recorded as complete")
	}
}

func TestScenarioRejectsMissingDAGEvidence(t *testing.T) {
	parent := store.Run{ID: "parent", Status: store.RunCompleted}
	if verifySwarmEvidence(t.Context(), store.NewMemory(), parent, nil, nil) == nil {
		t.Fatal("parent success without child evidence passed")
	}
}

func TestScenarioRejectsDuplicateShard(t *testing.T) {
	var a shardAudit
	read := providers.ToolCall{Name: "inspect_shard", Arguments: `{"shard":1}`}
	if a.record(read) != nil || a.record(read) == nil || a.complete() {
		t.Fatal("duplicate read accepted")
	}
}
