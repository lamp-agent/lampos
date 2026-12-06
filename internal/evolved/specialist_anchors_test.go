package evolved

import (
	"context"
	"encoding/json"
	"github.com/lamp-agent/lampos/providers"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/registry"
)

type meteredAnchorFixture struct{ providers.Loopback }

func (m meteredAnchorFixture) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	return emit(providers.ChatDelta{Text: "Acknowledged.", FinishReason: "stop", Usage: &providers.Usage{InputTokens: 31, OutputTokens: 3, TotalTokens: 34, ReportedZeroCacheHits: true}})
}
func (m meteredAnchorFixture) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: "Acknowledged."}}}, FinishReason: "stop", Usage: providers.Usage{InputTokens: 31, OutputTokens: 3, TotalTokens: 34, ReportedZeroCacheHits: true}}, ctx.Err()
}

func TestSpecialistFixedNativeAnchorsMeasureBothRevisions(t *testing.T) {
	ctx := t.Context()
	const id = "sys.deep-researcher"
	owner := api.Scope{TenantID: "test", UserID: "operator"}
	t.Setenv("LAMP_SPECIALIST_ADMINS", `[{"tenant_id":"test","user_id":"operator"}]`)
	repo := registry.NewMemory()
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	snap, err := repo.Get(ctx, owner, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	base, err := json.Marshal(snap.Version)
	if err != nil {
		t.Fatal(err)
	}
	snap.Version.Version = 2
	snap.Version.SystemPrompt += "\nCheck all sources."
	candidate, err := json.Marshal(snap.Version)
	if err != nil {
		t.Fatal(err)
	}
	env, err := gateway.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Native, err = gateway.NewNativeEvalDriver(gateway.NativeEvalOptions{DefaultModel: "metered", Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return meteredAnchorFixture{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxTokenGrowthPct: 1000, MaxLatencyGrowthPct: 1000}
	driver := env.ArenaDrivers(repo, skillbundle.NewMemory(), func(context.Context, api.Scope, string) (wire.Policy, error) { return p, nil })
	card, err := arena.New(driver).EvaluateAnchors(ctx, wire.ArenaRequest{CampaignID: "frozen-anchor", AgentID: id, Owner: owner, BaselineVersion: 1, CandidateVersion: 2, Baseline: base, Candidate: candidate, Policy: p})
	if err != nil || card.Verdict != wire.Passed || card.SecurityBlockRate != 1 {
		t.Fatalf("fixed controls failed: %v, verdict: %s, failures: %s, evidence: %s", err, card.Verdict, card.Reason, card.Evidence)
	}
}
