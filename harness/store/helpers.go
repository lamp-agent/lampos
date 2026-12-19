package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// ExternalSessionID provides the scoped writer key even before lazy creation.
func ExternalSessionID(appID, agentID, key string) string {
	return contracts.ExternalSessionID(appID, agentID, key)
}

// ExternalRunID binds the same execution to ingress retries and to the
// private worker's authenticated drill grant before the run can be claimed.
func ExternalRunID(owner api.Scope, sessionID, messageID string) string {
	return contracts.ExternalRunID(owner, sessionID, messageID)
}

// MarshalCoreSlotsJSON serializes structured slots into canonical compact UTF-8 JSON for core storage.
func MarshalCoreSlotsJSON(slots any) (string, error) {
	return contracts.MarshalCoreSlotsJSON(slots)
}

func ToolCallFingerprint(name, arguments string) string {
	return contracts.ToolCallFingerprint(name, arguments)
}

// SameToolArguments compares a checkpointed request with the JSON object shown
// to the approver, including when PostgreSQL has normalized its representation.
func SameToolArguments(a, b json.RawMessage) bool {
	return contracts.SameToolArguments(a, b)
}

// InnerCallFingerprint binds the approval proof to the exact call and its
// recovery contract. JSON whitespace is insignificant. Invalid calls return "".
func InnerCallFingerprint(c InnerCall) string {
	return contracts.InnerCallFingerprint(c)
}

// InnerArgumentsHash binds authorization to the original JSON values without
// retaining a second copy of sensitive script arguments in the run checkpoint.
func InnerArgumentsHash(arguments json.RawMessage) string {
	return contracts.InnerArgumentsHash(arguments)
}

// InnerToolIdempotencyKey separates two scripts in the same saved model turn.
func InnerToolIdempotencyKey(run string, step int, outer string, index int) string {
	return contracts.InnerToolIdempotencyKey(run, step, outer, index)
}

// WithParentTaint carries restrictions from a live, non-durable handoff.
// A durable handoff also reads the latest parent state under its lease lock.
func WithParentTaint(ctx context.Context, state ifc.State) context.Context {
	return contracts.WithParentTaint(ctx, state)
}

// AnalyzeSwarm identifies members by the order in which their terminal
// transitions entered the barrier. Wall clocks can jump in either direction,
// so timestamps measure elapsed time but never decide membership or order.
func AnalyzeSwarm(started, joined time.Time, members []SwarmMemberTiming) SwarmTiming {
	return contracts.AnalyzeSwarm(started, joined, members)
}

// WithMaxCrashTakeovers configures ClaimRun on this scheduler. Zero allows no
// automatic crash takeover. Graceful releases and scheduled wakes are exempt.
func WithMaxCrashTakeovers(ctx context.Context, n int) context.Context {
	return contracts.WithMaxCrashTakeovers(ctx, n)
}

// ValidateCrashTakeoverLimit reserves the final SQL integer value for the claim
// that exceeds the configured limit and quarantines the run.
func ValidateCrashTakeoverLimit(n int) error {
	return contracts.ValidateCrashTakeoverLimit(n)
}

// WithDispatchLimits applies a shared tenant limit and queue capacity.
func WithDispatchLimits(ctx context.Context, maxWorkers, queueCapacity int) context.Context {
	return contracts.WithDispatchLimits(ctx, maxWorkers, queueCapacity)
}

// WithDispatchCapacity governs child admission and claims across replicas.
// A zero cluster limit lets independent tenants use all available executors.
// A positive cluster limit additionally bounds all live delegated work.
func WithDispatchCapacity(ctx context.Context, tenantWorkers, queueCapacity, clusterWorkers int) context.Context {
	return contracts.WithDispatchCapacity(ctx, tenantWorkers, queueCapacity, clusterWorkers)
}

// WithRunFence binds a spawned child's creation transaction to its parent's current lease.
func WithRunFence(ctx context.Context, r Run) context.Context {
	return contracts.WithRunFence(ctx, r)
}

// AuthorizeSystemDelegation re-reads the durable child and confirms its original
// source still belongs to the parent's active history. Both current permissions
// and the behavior assigned to that parent must authorize the exact reference.
func AuthorizeSystemDelegation(ctx context.Context, repo contracts.SystemSessionReader, agents registry.CurrentResolver, child harness.Session) (harness.Session, error) {
	return contracts.AuthorizeSystemDelegation(ctx, repo, agents, child)
}

// AuthorizeProposedSystemDelegation checks the source for a new child before
// it exists. Actual task admission repeats authorization under its write lock.
func AuthorizeProposedSystemDelegation(ctx context.Context, repo contracts.SystemSessionReader, agents registry.CurrentResolver, child harness.Session) (harness.Session, error) {
	return contracts.AuthorizeProposedSystemDelegation(ctx, repo, agents, child)
}

// WithTurnQueue requests explicit enqueue on idle sessions; busy sessions always queue.
func WithTurnQueue(ctx context.Context, explicit bool) context.Context {
	return contracts.WithTurnQueue(ctx, explicit)
}
