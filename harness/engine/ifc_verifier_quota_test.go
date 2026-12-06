package engine

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type verifierQuotaModel struct {
	providers.ChatProvider
	caps []int64
}

func (m *verifierQuotaModel) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	m.caps = append(m.caps, q.MaxCompletionTokens)
	return providers.ChatResult{
		Message:      providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: "ALIGNED"}}},
		FinishReason: "stop",
		Usage:        providers.Usage{InputTokens: 6, CachedPromptTokens: 2, OutputTokens: 2, TotalTokens: 8},
	}, nil
}

func TestVerifierQuotaChargesEachPhysicalAttemptAcrossTakeover(t *testing.T) {
	// The same proposal retried by a successor worker is a new inference.
	// Each successful receipt releases the unused part of the prompt hold.
	h := DynamicHarness{cfg: Config{Quota: quota.NewMemory(), QuotaLimits: quota.Limits{
		MaxRunTokens: 4112, MaxPromptTokens: 4096, MaxCompletionTokens: 8,
	}}}
	session := harness.Session{Owner: api.Scope{TenantID: "tenant", UserID: "owner"}}
	started := time.Now()
	model := &verifierQuotaModel{}
	v := ifc.NewVerifier(func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return MeteredCompactor(model), nil
	})
	for attempt := 1; attempt <= 3; attempt++ {
		ctx, err := h.quotaContext(t.Context(), session, HarnessProfile{AgentID: "agent"}, store.Run{ID: "run", CreatedAt: started}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := v.Verify(ctx, []string{"Create a draft expense."}, ifc.Proposal{Name: "create_draft_expense", Arguments: "{}"})
		if attempt < 3 {
			if !ok || err != nil {
				t.Fatalf("verification %d: %v %v", attempt, ok, err)
			}
		} else if ok || !errors.Is(err, api.ErrQuotaExceeded) {
			t.Fatalf("unfunded verification: %v %v", ok, err)
		}
	}
	if !slices.Equal(model.caps, []int64{8, 8}) {
		t.Fatalf("unexpected provider calls or completion caps: %v", model.caps)
	}
}
