// Package chaos carries bounded fault decisions for authenticated drill requests.
// A decision belongs to one signed compartment and is never a process-wide switch.
package chaos

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type Point string

const (
	HTTP503           Point = "llm.http_503"
	HTTP429           Point = "llm.http_429"
	StreamStall       Point = "llm.stream_stall"
	StreamDrop        Point = "llm.stream_drop"
	ValkeyDown        Point = "storage.valkey_unavailable"
	ArtifactLatency   Point = "storage.artifact_latency"
	SandboxWakeFail   Point = "sandbox.wake_fail"
	EnricherStall     Point = "bff.enricher_timeout"
	AbortModelSaved   Point = "runtime.abort_model_saved"
	AbortToolDispatch Point = "runtime.abort_tool_dispatch"
)

const maxDelay = 25 * time.Millisecond

var ErrCheckpoint = errors.New("drill worker stopped at a committed checkpoint")

type TokenVerifier interface {
	VerifyChaosToken(string, traffic.Compartment) (identity.ChaosGrant, error)
}

type Gate struct {
	enabled  bool
	verifier TokenVerifier
	mu       sync.Mutex
	runs     map[string]runBinding
}

func NewGate(enabled bool, verifier TokenVerifier) (*Gate, error) {
	if enabled && verifier == nil {
		return nil, errors.New("drill verifier required")
	}
	return &Gate{enabled: enabled, verifier: verifier, runs: make(map[string]runBinding)}, nil
}

// Admit verifies the scoped signature before allocating any rule state. A
// disabled deployment rejects a tagged request, including an otherwise valid token.
func (g *Gate) Admit(ctx context.Context, scope traffic.Compartment, raw string) (context.Context, error) {
	if g == nil || !g.enabled || scope.Class != traffic.DrillShadow || scope.Validate() != nil || raw == "" {
		return nil, api.ErrForbidden
	}
	grant, err := g.verifier.VerifyChaosToken(raw, scope)
	if err != nil || grant.Compartment != scope {
		return nil, api.ErrForbidden
	}
	deadline := grant.VerifiedDeadline()
	now := time.Now()
	if !deadline.After(now) || !grant.ExpiresAt.After(now) {
		return nil, api.ErrForbidden
	}
	ctx, err = traffic.WithContext(ctx, scope)
	if err != nil {
		return nil, err
	}
	p := &plan{gate: g, scope: scope, deadline: deadline, expires: grant.ExpiresAt, rules: make(map[Point]*atomic.Bool, len(grant.FaultRules))}
	for _, name := range grant.FaultRules {
		point := Point(name)
		if !traffic.ValidFaultRule(name) || p.rules[point] != nil {
			return nil, api.ErrForbidden
		}
		p.rules[point] = new(atomic.Bool)
	}
	return context.WithValue(ctx, planKey{}, p), nil
}

type planKey struct{}
type plan struct {
	gate     *Gate
	scope    traffic.Compartment
	deadline time.Time
	expires  time.Time
	rules    map[Point]*atomic.Bool
}

func active(ctx context.Context) *plan {
	p, _ := ctx.Value(planKey{}).(*plan)
	if p == nil {
		return nil
	}
	c, ok := traffic.FromContext(ctx)
	now := time.Now()
	if !ok || c != p.scope || ctx.Err() != nil || !now.Before(p.deadline) || !now.Before(p.expires) {
		return nil
	}
	return p
}

func take(p *plan, point Point) bool {
	if p == nil {
		return false
	}
	trigger := p.rules[point]
	return trigger != nil && trigger.CompareAndSwap(false, true)
}

// Take consumes one rule in a request's verified compartment. Its child
// contexts share a single budget, including concurrent calls and retries.
func Take(ctx context.Context, point Point) bool { return take(active(ctx), point) }

// VerifiedDeadline bounds any request handling or stream holding this grant.
func VerifiedDeadline(ctx context.Context) (time.Time, bool) {
	p := active(ctx)
	if p == nil {
		return time.Time{}, false
	}
	return p.deadline, true
}

// ModelFailure produces at most one deterministic primary-endpoint fault
// per attempt. A partial response is delivered before the terminal error.
func ModelFailure(ctx context.Context, publish func(Point) error) (bool, error) {
	p := active(ctx)
	if p == nil {
		return false, nil
	}
	for _, point := range [...]Point{HTTP429, HTTP503, StreamStall, StreamDrop} {
		if take(p, point) {
			if publish != nil && (point == StreamStall || point == StreamDrop) {
				if err := publish(point); err != nil {
					return true, err
				}
			}
			return true, outcome(ctx, point)
		}
	}
	return false, nil
}

// TakeFor also checks the actual owner of the operation at multi-owner boundaries.
func TakeFor(ctx context.Context, tenant, user string, point Point) bool {
	p := active(ctx)
	return p != nil && p.scope.TenantID == tenant && p.scope.UserID == user && take(p, point)
}

func CheckFor(ctx context.Context, tenant, user string, point Point) error {
	if !TakeFor(ctx, tenant, user, point) {
		return nil
	}
	return outcome(ctx, point)
}

func Check(ctx context.Context, point Point) error {
	if !Take(ctx, point) {
		return nil
	}
	return outcome(ctx, point)
}

func outcome(ctx context.Context, point Point) error {
	switch point {
	case HTTP429:
		return fault.UpstreamHTTP(http.StatusTooManyRequests, time.Second, nil)
	case HTTP503, SandboxWakeFail, ValkeyDown, StreamDrop:
		return fault.New(fault.TransientUpstream, api.ErrUnavailable)
	case StreamStall, ArtifactLatency, EnricherStall:
		// Deliver the adapter's timeout outcome without keeping a worker past
		// its real request deadline, even when the fixture has a long timeout.
		wait := maxDelay
		if p, ok := ctx.Value(planKey{}).(*plan); ok {
			wait = min(wait, time.Until(p.deadline), time.Until(p.expires))
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return fault.New(fault.TransientUpstream, context.DeadlineExceeded)
		}
	case AbortModelSaved, AbortToolDispatch:
		return ErrCheckpoint
	default:
		return api.ErrInvalid
	}
}
