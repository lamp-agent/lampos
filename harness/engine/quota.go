package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func tighter(a, b int64) int64 {
	if a == 0 {
		return b
	}
	if b == 0 {
		return a
	}
	return min(a, b)
}

type meterKey struct{}
type runMeter struct {
	receipts   store.RunUsageStore
	claim      store.Run
	enforced   bool
	ledger     quota.Ledger
	scope      quota.Scope
	mediaOwner string
	limits     quota.Limits
	mu         sync.Mutex
	toolErr    error
}

func meter(ctx context.Context) *runMeter    { m, _ := ctx.Value(meterKey{}).(*runMeter); return m }
func QuotaEnforced(ctx context.Context) bool { m := meter(ctx); return m != nil && m.enforced }

// ChargeMedia reserves fixed units under the authenticated actor and the durable
// operation ID. Receipt reuse is delegated to the same ledger as model usage.
func ChargeMedia(ctx context.Context, id string, units int64) error {
	m := meter(ctx)
	if m == nil || !m.enforced {
		return nil
	}
	ledger, ok := m.ledger.(quota.MediaLedger)
	if !ok {
		return fmt.Errorf("%w: no media quota ledger", api.ErrInvalid)
	}
	scope := m.scope
	scope.User = m.mediaOwner
	err := ledger.ReserveMedia(ctx, scope, m.limits, "media:"+id, units)
	if err != nil {
		m.mu.Lock()
		if m.toolErr == nil {
			m.toolErr = err
		}
		m.mu.Unlock()
	}
	return err
}
func (h *DynamicHarness) quotaContext(ctx context.Context, s harness.Session, p HarnessProfile, run store.Run, actor *api.Participant) (context.Context, error) {
	c, err := traffic.ForOwner(s.Owner.TenantID, s.Owner.UserID)
	if err != nil {
		return ctx, err
	}
	appID := s.AppID
	if c.Class == traffic.DrillShadow {
		if appID != "" && appID != c.AppID {
			return ctx, traffic.ErrChaosOnRealUserForbidden
		}
		// A primary session can be provisioned before its business room exists.
		// Its authenticated application still owns the synthetic quota account.
		appID = c.AppID
	}
	ctx, err = traffic.WithContext(ctx, c)
	if err != nil {
		return nil, err
	}
	l := h.cfg.QuotaLimits
	l.AgentDailyTokens = tighter(l.AgentDailyTokens, p.QuotaLimits.AgentDailyTokens)
	l.MaxRunTokens = tighter(l.MaxRunTokens, p.QuotaLimits.MaxRunTokens)
	l.MaxRunSteps = tighter(l.MaxRunSteps, p.QuotaLimits.MaxRunSteps)
	l.MaxRunToolCalls = tighter(l.MaxRunToolCalls, p.QuotaLimits.MaxRunToolCalls)
	user := s.Owner.UserID
	if s.AppID != "" {
		if c.Class == traffic.Live && h.cfg.AppDailyTokenQuota != nil {
			n, err := h.cfg.AppDailyTokenQuota(ctx, s.AppID)
			if err != nil {
				return ctx, err
			}
			l.AppDailyTokens = tighter(l.AppDailyTokens, n)
		}
		if actor != nil && actor.ActorType == "HUMAN" {
			user = actor.ActorID
		}
	}
	if err := l.Validate(); err != nil {
		return ctx, err
	}
	var receipts store.RunUsageStore
	if run.LeaseEpoch > 0 {
		receipts, _ = h.cfg.Durable.(store.RunUsageStore)
	}
	enforced := l.Enabled() || h.cfg.Media != nil
	if !enforced && receipts == nil {
		return ctx, nil
	}
	m := &runMeter{
		receipts: receipts, claim: run, enforced: enforced, ledger: h.cfg.Quota, limits: l,
		mediaOwner: s.Owner.UserID,
		scope:      quota.Scope{App: appID, Tenant: s.Owner.TenantID, Agent: p.AgentID, User: user, Run: run.ID, CreatedAt: run.CreatedAt},
	}
	ctx = ifc.WithVerifierMeter(ctx, MeteredCompactor)
	return context.WithValue(ctx, meterKey{}, m), nil
}

// A logical tool charge precedes admission. Stable operation IDs make repeat
// attach/poll or memo playback free; a separately approved uncertain attempt has a new operation.
func chargeTool(ctx context.Context, id string) error {
	m := meter(ctx)
	if m == nil {
		return nil
	}
	op := "tool:" + id
	var err error
	if m.limits.Enabled() {
		_, err = m.ledger.Reserve(ctx, m.scope, m.limits, quota.Charge{Operation: op, Tool: true})
	}
	if err == nil && m.receipts != nil {
		err = m.record(ctx, op, api.RunUsage{ToolCalls: 1})
	}
	if err != nil {
		m.mu.Lock()
		if m.toolErr == nil {
			m.toolErr = err
		}
		m.mu.Unlock()
	}
	return err
}
func toolMeterError(ctx context.Context) error {
	m := meter(ctx)
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.toolErr
}

// Adapters which can bound the routed model's full prompt, including visual
// tokens and hidden template instructions, may expose that billing contract.
// A URL or its encoded length alone cannot bound vision tokens.
type promptBounder interface {
	PromptTokenUpperBound(context.Context, providers.ChatRequest) (int64, error)
}

func promptReservation(ctx context.Context, provider providers.ChatProvider, req providers.ChatRequest, configured int64) (int64, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return 0, err
	}
	// Include all text, tool schemas and calls, plus protocol template framing.
	// A configured allowance may increase this reservation, never reduce it.
	n := int64(len(b)) + 128 + 64*int64(len(req.Messages)+len(req.Tools))
	for _, message := range req.Messages {
		// The JSON estimate intentionally cannot serialize private provider
		// state. Reserve its encoded size without exposing the replay bytes.
		n += int64(message.Continuation.Size())
	}
	n = max(n, configured)
	if p, ok := provider.(promptBounder); ok {
		total, err := p.PromptTokenUpperBound(ctx, req)
		if err != nil {
			return 0, err
		}
		if total < 0 {
			return 0, fmt.Errorf("%w: unknown provider prompt bound", api.ErrQuotaExceeded)
		}
		return max(n, total), nil
	}
	for _, msg := range req.Messages {
		for _, part := range msg.Parts {
			if part.ImageURL != "" {
				return 0, fmt.Errorf("%w: provider has no visual token bound", api.ErrQuotaExceeded)
			}
		}
	}
	return n, nil
}

func (m *runMeter) model(ctx context.Context, provider providers.ChatProvider, req *providers.ChatRequest) (quota.Reservation, error) {
	// Installing media generation keeps a meter for its paid receipts even
	// without limits. Plain text then has no reservation to put on the ledger.
	// Each physical provider call can be billed, even if its checkpoint is lost.
	c := quota.Charge{Operation: "model:" + uuid()}
	if !m.limits.Enabled() {
		return quota.Reservation{Charge: c}, nil
	}
	if m.limits.TokenLimited() {
		var err error
		c.Prompt, err = promptReservation(ctx, provider, *req, m.limits.MaxPromptTokens)
		if err != nil {
			return quota.Reservation{}, err
		}
		c.Output = m.limits.MaxCompletionTokens
		if c.Output == 0 {
			c.Output = 1024
		}
		if req.MaxCompletionTokens > 0 {
			c.Output = min(c.Output, req.MaxCompletionTokens)
		}
	}
	t, err := m.ledger.Reserve(ctx, m.scope, m.limits, c)
	if err == nil && c.Output > 0 {
		req.MaxCompletionTokens = t.Output
	}
	return t, err
}

func (m *runMeter) settle(ctx context.Context, t quota.Reservation, u providers.Usage) error {
	if !m.limits.TokenLimited() {
		return nil
	}
	// Missing/incomplete usage (including lost responses) leaves the full
	// reservation in place. A report exceeding the hold is recorded as debt.
	if u.InputTokens == 0 && u.OutputTokens == 0 {
		return nil
	}
	if err := u.ValidateAfter(providers.Usage{}); err != nil {
		return err
	}
	done, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return m.ledger.Settle(done, t, u.InputTokens+u.OutputTokens)
}

type meteredChat struct{ providers.ChatProvider }

// Session maintenance after the terminal commit has no live execution lease.
// Its provider quota still settles independently of the completed run.
type postTurnMaintenanceKey struct{}

// The ledger reserves upper bounds before dispatch. Run usage records only
// provider receipts and admitted logical tool calls under the execution fence.
func (m *runMeter) record(ctx context.Context, op string, u api.RunUsage) error {
	done, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := m.receipts.RecordRunUsage(done, m.claim, op, u); err != nil {
		return fmt.Errorf("%w: record run usage: %w", errCheckpointIO, err)
	}
	return nil
}

func (m *runMeter) recordModel(ctx context.Context, op string, u providers.Usage) error {
	cost, priced, err := u.CostMicros()
	if err != nil {
		return fmt.Errorf("invalid provider receipt: %w", err)
	}
	usage := api.RunUsage{
		InputTokens: u.InputTokens, CachedTokens: u.CachedPromptTokens,
		OutputTokens: u.OutputTokens, CostMicros: cost,
	}
	if !priced {
		usage.UnpricedCalls = 1
	}
	if ifc.IsVerification(ctx) {
		usage.VerifierCalls = 1
	}
	return m.record(ctx, op, usage)
}

// MeteredCompactor applies the run's billing scope only when the compactor
// actually calls the provider. It can also wrap the normal streaming provider.
func MeteredCompactor(base providers.ChatProvider) providers.ChatProvider {
	if _, ok := base.(meteredChat); ok {
		return base
	}
	return meteredChat{base}
}
func (c meteredChat) Complete(ctx context.Context, req providers.ChatRequest) (providers.ChatResult, error) {
	m := meter(ctx)
	if m == nil {
		return c.ChatProvider.Complete(ctx, req)
	}
	t, err := m.model(ctx, c.ChatProvider, &req)
	if err != nil {
		return providers.ChatResult{}, err
	}
	got, err := c.ChatProvider.Complete(ctx, req)
	return got, m.finish(ctx, t, got.Usage, got.FinishReason, err)
}
func (m *runMeter) finish(ctx context.Context, t quota.Reservation, usage providers.Usage, reason string, providerErr error) error {
	// Keep uncertain quota holds on interrupted calls. A valid cumulative
	// receipt already received before an interruption is still observable.
	if providerErr != nil && usage == (providers.Usage{}) {
		return providerErr
	}
	var receiptErr error
	if m.receipts != nil && ctx.Value(postTurnMaintenanceKey{}) != true {
		receiptErr = m.recordModel(ctx, t.Charge.Operation, usage)
	}
	if providerErr != nil {
		if receiptErr != nil {
			return errors.Join(providerErr, receiptErr)
		}
		return providerErr
	}
	if err := m.settle(ctx, t, usage); err != nil || receiptErr != nil {
		if receiptErr != nil {
			return errors.Join(receiptErr, err)
		}
		return err
	}
	if reason == "length" && t.Output < t.Charge.Output {
		return fmt.Errorf("%w: completion reached remaining token budget", api.ErrQuotaExceeded)
	}
	return nil
}
func (c meteredChat) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	m := meter(ctx)
	if m == nil {
		return providers.StreamSelected(ctx, c.ChatProvider, req, emit)
	}
	t, err := m.model(ctx, c.ChatProvider, &req)
	if err != nil {
		return err
	}
	var usage providers.Usage
	var finish string
	err = providers.StreamSelected(ctx, c.ChatProvider, req, func(d providers.ChatDelta) error {
		if d.FinishReason != "" {
			finish = d.FinishReason
		}
		if d.Usage != nil {
			if err := d.Usage.ValidateAfter(usage); err != nil {
				return err
			}
			usage = *d.Usage
		}
		return emit(d)
	})
	return m.finish(ctx, t, usage, finish, err)
}

func quotaToolFailure(ctx context.Context, err error) error {
	if e := toolMeterError(ctx); e != nil {
		return e
	}
	if errors.Is(err, api.ErrQuotaExceeded) {
		return err
	}
	return nil
}
