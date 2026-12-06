package identity

import (
	"context"
	"github.com/lamp-agent/lampos/api"
)

type releaseProbeKey struct{}
type controlScopeKey struct{}
type cancellationProbeKey struct{}

// CancellationProbeContext queries the durable owner decision for an admitted
// job. A lease expiry or a worker handoff alone must not terminate that job.
func CancellationProbeContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, cancellationProbeKey{}, true)
}

func IsCancellationProbe(ctx context.Context) bool {
	probe, _ := ctx.Value(cancellationProbeKey{}).(bool)
	return probe
}

// ManualControlContext identifies the exact gateway-authorized operation that
// computerd asks the runtime to check against the current session and blueprint.
func ManualControlContext(ctx context.Context, scope string) context.Context {
	return context.WithValue(ctx, controlScopeKey{}, scope)
}

func ManualControlScope(ctx context.Context) string {
	scope, _ := ctx.Value(controlScopeKey{}).(string)
	return scope
}

// LeaseReleaseContext is solely for relinquishing a previously acquired
// reference whose exact run, session and epoch are checked by computerd.
func LeaseReleaseContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, releaseProbeKey{}, true)
}

func IsLeaseRelease(ctx context.Context) bool {
	release, _ := ctx.Value(releaseProbeKey{}).(bool)
	return release
}

// LeaseProbe is sent by computerd to the authority that owns this run.
type LeaseProbe struct {
	Owner            api.Scope `json:"owner"`
	RunID            string    `json:"run_id"`
	SessionID        string    `json:"session_id"`
	Epoch            uint64    `json:"lease_epoch"`
	AgentID          string    `json:"agent_id"`
	AgentVersion     int       `json:"agent_version"`
	ReleaseOnly      bool      `json:"release_only,omitempty"`
	ControlScope     string    `json:"control_scope,omitempty"`
	CancellationOnly bool      `json:"cancellation_only,omitempty"`
}

func NewLeaseProbe(owner api.Scope, a Actor) LeaseProbe {
	return LeaseProbe{Owner: owner, RunID: a.RunID, SessionID: a.SessionID, Epoch: a.LeaseEpoch, AgentID: a.AgentID, AgentVersion: a.AgentVersion}
}

func (q LeaseProbe) Actor() Actor {
	return Actor{RunID: q.RunID, SessionID: q.SessionID, LeaseEpoch: q.Epoch, AgentID: q.AgentID, AgentVersion: q.AgentVersion}
}
