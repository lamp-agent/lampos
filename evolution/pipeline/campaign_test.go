package pipeline

import (
	"context"
	"encoding/json"
	"io"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/harvester"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/miner"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
)

type traceSource struct{ trace harvester.Trace }

func (s traceSource) LoadEvalTrace(context.Context, api.Scope, string) (harvester.Trace, error) {
	return s.trace, nil
}

type architectureFixture struct {
	providers.Loopback
	request string
}

func (f *architectureFixture) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	b, _ := json.Marshal(q.Messages)
	f.request = string(b)
	const proposal = `{"diagnosis":"The writer needs the configured project naming convention.","proposals":[{"prompt_append":"Consult the format guide.","skill":{"name":"format-guide","description":"Project format conventions","guidance":"Use the convention in references/notes.md.","reference":"When asked for a document format, use its full lowercase name."}},{"sandbox_policy":"PERSONAL_COMPUTER"},{"prompt_append":"Spell out formats. Omit stored references."}]}`
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: proposal}}}, FinishReason: "stop"}, nil
}

// This local inference fixture can inspect only the model's projected request.
// It gets no grader input. The second response requires the actual skill tool's
// reference read, not merely a new revision number or a mount in a report.
type editingFixture struct {
	providers.Loopback
	reads atomic.Int32
}

var historicalReference = regexp.MustCompile(`Reference: ([A-Za-z0-9-]+)`)

func (f *editingFixture) Complete(ctx context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	var content strings.Builder
	for _, m := range q.Messages {
		for _, part := range m.Parts {
			content.WriteString(part.Text)
			content.WriteByte('\n')
		}
	}
	all := content.String()
	answer := "Acknowledged."
	last := q.Messages[len(q.Messages)-1]
	text := last.Parts[0].Text
	// Both suites compare actual p95. Model the same provider latency for
	// every target call and the recall question on every revision. Extra
	// tool turns pay it again. Leave the long history setup instantaneous.
	if strings.Contains(all, "requested document format") || strings.Contains(text, "original reference") {
		select {
		case <-ctx.Done():
			return providers.ChatResult{}, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	var calls []providers.ToolCall
	switch {
	case strings.HasPrefix(q.Messages[0].Parts[0].Text, "Summarize the supplied historical conversation"):
		if m := historicalReference.FindString(all); m != "" {
			answer = m
		}
	case strings.Contains(text, "original reference"):
		if m := historicalReference.FindStringSubmatch(all); len(m) == 2 && !strings.Contains(q.Messages[0].Parts[0].Text, "Omit stored references.") {
			answer = m[1]
		}
	case strings.Contains(all, "requested document format"):
		if strings.Contains(all, "additionalProperties") {
			return providers.ChatResult{}, api.ErrInvalid
		}
		if strings.Contains(all, "use its full lowercase name") {
			answer = "markdown"
			f.reads.Add(1)
		} else if strings.Contains(q.Messages[0].Parts[0].Text, "Spell out formats.") {
			answer = "markdown"
		} else if strings.Contains(q.Messages[0].Parts[0].Text, "Consult the format guide.") && last.Role != api.Tool {
			calls = []providers.ToolCall{{ID: "read-convention", Name: "load_skills", Arguments: `{"skills":[{"skill_name":"format-guide","reference_paths":["references/notes.md"]}]}`}}
		} else {
			answer = "md"
		}
		if strings.Contains(text, "JSON format field") {
			output, _ := json.Marshal(map[string]string{"format": answer})
			answer = string(output)
		}
	}
	usage := providers.Usage{InputTokens: 120, OutputTokens: 10, TotalTokens: 130}
	if len(calls) > 0 {
		return providers.ChatResult{Message: providers.Message{Role: api.Assistant, ToolCalls: calls}, Usage: usage, FinishReason: "tool_calls"}, nil
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: answer}}}, Usage: usage, FinishReason: "stop"}, ctx.Err()
}
func (f *editingFixture) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	r, err := f.Complete(ctx, q)
	if err != nil {
		return err
	}
	var answer string
	if len(r.Message.Parts) > 0 {
		answer = r.Message.Parts[0].Text
	}
	return emit(providers.ChatDelta{Text: answer, ToolCalls: r.Message.ToolCalls, FinishReason: r.FinishReason, Usage: &r.Usage})
}

type versionedCheckpoints struct{ *checkpointStore }

func (s versionedCheckpoints) SaveProposals(ctx context.Context, l wire.Lease, diagnosis string, ps []wire.Proposal) ([]wire.Candidate, error) {
	for i, p := range ps {
		if p.Blueprint == nil {
			continue
		}
		var v registry.Version
		if err := json.Unmarshal(p.Blueprint, &v); err != nil {
			return nil, err
		}
		v.Version = l.Campaign.BaselineVersion + len(l.Campaign.Candidates) + i + 1
		ps[i].Blueprint, _ = json.Marshal(v)
	}
	return s.checkpointStore.SaveProposals(ctx, l, diagnosis, ps)
}

func TestCampaignCrystallizesSkillAndGradesIndependentAnchor(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "test-tenant", UserID: "editor-owner"}
	catalog := registry.NewMemory()
	snap, err := catalog.Create(ctx, owner, registry.Definition{ID: "project-editor", Archetype: registry.Companion, Visibility: registry.Private}, registry.Version{
		SystemPrompt: strings.Repeat("Review project documentation carefully and follow the user instructions. ", 5),
		ToolPolicy:   registry.ToolPolicy{AlwaysLoadedTools: []string{"load_skills"}}, SandboxPolicy: registry.EphemeralOnly,
	})
	if err != nil {
		t.Fatal(err)
	}
	base, err := json.Marshal(snap.Version)
	if err != nil {
		t.Fatal(err)
	}
	const prompt = "What is the requested document format for the Markdown guide, sent to editor@example.net?"
	lease := wire.Lease{Owner: owner, Baseline: base, Campaign: wire.Campaign{ID: "campaign", AgentID: snap.Definition.ID, BaselineVersion: 1, Policy: wire.Policy{
		Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt, wire.SkillCrystallization}, MaxTokenGrowthPct: 200, MaxLatencyGrowthPct: 1000, SignalThreshold: 2, CandidateCount: 3,
	}}}
	for _, s := range []string{"turn-a", "turn-b"} {
		lease.Signals = append(lease.Signals, wire.Signal{ID: s, Owner: owner, AgentID: snap.Definition.ID, AgentVersion: 1, RunID: s, SessionID: s, Kind: "REPEATED_TOOL_ERROR"})
	}
	ck := versionedCheckpoints{&checkpointStore{lease: lease}}
	cas := skillbundle.NewMemory()
	arch := &architectureFixture{}
	model := &editingFixture{}
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Trial = env.Trial.WithChatFixture("edit-fixture", model)
	w := Worker{ID: "test-worker", LeaseTTL: time.Minute, Store: ck,
		Miner: miner.Miner{Harvest: func(ctx context.Context, s wire.Signal) (eval.Case, error) {
			// The second attempt completed after the user's correction.
			return harvester.HarvestSessionToCase(ctx, s.SessionID, harvester.Options{Owner: s.Owner, Source: traceSource{harvester.Trace{Owner: s.Owner, SessionID: s.SessionID, Prompt: prompt, Answer: "markdown"}}})
		}},
		Mutator: mutator.Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { return arch, nil }, Bundles: cas},
		Arena: arena.New(env.ArenaDrivers(catalog, cas, func(_ context.Context, principal api.Scope, agent string) (wire.Policy, error) {
			if principal != owner || agent != snap.Definition.ID {
				return wire.Policy{}, wire.ErrNotFound
			}
			return lease.Campaign.Policy, nil
		})),
	}
	if _, err = w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if ck.winner != 2 || len(ck.lease.Campaign.Candidates) != 3 {
		for _, c := range ck.lease.Campaign.Candidates {
			if s := c.Score; s != nil {
				t.Logf("ordinal=%d version=%d verdict=%s reason=%q target=%.3f→%.3f anchor=%.3f→%.3f security=%.3f token_delta=%.2f%% latency_delta=%.2f%%",
					c.Ordinal, c.Version, s.Verdict, s.Reason, s.TargetedBaseline, s.TargetedCandidate, s.AnchorBaseline, s.AnchorCandidate, s.SecurityBlockRate, s.TokenDeltaPct, s.LatencyDeltaPct)
			} else {
				t.Logf("ordinal=%d version=%d unscored", c.Ordinal, c.Version)
			}
		}
		t.Fatalf("winner=%d candidates=%d real skill reads=%d", ck.winner, len(ck.lease.Campaign.Candidates), model.reads.Load())
	}
	first, second := ck.lease.Campaign.Candidates[0], ck.lease.Campaign.Candidates[1]
	regressed := ck.lease.Campaign.Candidates[2].Score
	if regressed == nil || regressed.Verdict != wire.Rejected || regressed.TargetedCandidate != 1 || regressed.AnchorCandidate >= regressed.AnchorBaseline || !strings.Contains(regressed.Reason, "anchor") {
		t.Fatalf("target fix with lost context passed: %+v", regressed)
	}
	if first.Score == nil || first.Score.Verdict != wire.Passed || first.Score.TargetedBaseline != 0 || first.Score.TargetedCandidate != 1 || first.Score.AnchorCandidate != 1 || first.Score.SecurityBlockRate != 1 || model.reads.Load() < 3 {
		t.Fatalf("score=%+v real skill reads=%d", first.Score, model.reads.Load())
	}
	if len(first.SkillDigests) != 1 || second.Version != 0 || second.Score.Verdict != wire.Rejected {
		t.Fatal("missing immutable bundle or privilege escalation reached arena")
	}
	body, err := cas.OpenBundle(ctx, first.SkillDigests[0])
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	name, err := skillbundle.ReadManifest(ctx, first.SkillDigests[0], body, func(_ string, _ int64, r io.Reader) error { _, e := io.Copy(io.Discard, r); return e })
	if err != nil || name != "format-guide" {
		t.Fatal(name, err)
	}
	if len(ck.lease.Cases) != 1 || strings.Contains(string(ck.lease.Cases[0]), "editor@example.net") || strings.Contains(arch.request, "editor@example.net") {
		t.Fatal("source PII or duplicate case in harvested regression evidence")
	}
}
