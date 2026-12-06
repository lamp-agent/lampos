package chaos

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

type runBinding struct {
	run, session string
	plan         *plan
}

// BindRun returns an opaque reference for the private worker serving this
// drill. The canonical run never stores a bearer token or an executable rule.
func (g *Gate) BindRun(ctx context.Context, owner api.Scope, session, run string) (string, error) {
	p := active(ctx)
	if p == nil {
		return "", nil
	}
	if g == nil || p.gate != g || p.scope.TenantID != owner.TenantID || p.scope.UserID != owner.UserID || session == "" || run == "" {
		return "", api.ErrForbidden
	}
	var id [16]byte
	rand.Read(id[:])
	ref := hex.EncodeToString(id[:])
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	for k, b := range g.runs {
		if !now.Before(b.plan.deadline) || !now.Before(b.plan.expires) {
			delete(g.runs, k)
		}
	}
	if len(g.runs) >= 1024 {
		return "", api.ErrQuotaExceeded
	}
	g.runs[ref] = runBinding{run: run, session: session, plan: p}
	return ref, nil
}

// ResumeRun only reattaches a locally verified grant. A replacement host with
// an empty registry executes its normal shadow cassette without injecting a
// fault. Even an unexpired reference cannot move to another owner or run.
func (g *Gate) ResumeRun(ctx context.Context, ref string, owner api.Scope, session, run string) (context.Context, error) {
	if g == nil || !g.enabled || ref == "" {
		return ctx, nil
	}
	g.mu.Lock()
	b, ok := g.runs[ref]
	g.mu.Unlock()
	if !ok {
		return ctx, nil
	}
	if b.run != run || b.session != session || b.plan.scope.TenantID != owner.TenantID || b.plan.scope.UserID != owner.UserID {
		return nil, api.ErrForbidden
	}
	if time.Now().After(b.plan.deadline) || time.Now().After(b.plan.expires) {
		return ctx, nil
	}
	ctx, err := traffic.WithContext(ctx, b.plan.scope)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, planKey{}, b.plan), nil
}

// ForgetRun removes the opaque handle after a failed admission or terminal step.
func (g *Gate) ForgetRun(ref string) {
	if g != nil && ref != "" {
		g.mu.Lock()
		delete(g.runs, ref)
		g.mu.Unlock()
	}
}
