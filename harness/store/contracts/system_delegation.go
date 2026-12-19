package contracts

import (
	"context"
	"reflect"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
)

func nilStoreComponent(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	return r.Kind() == reflect.Ptr && r.IsNil()
}

type SystemSessionReader interface {
	Get(context.Context, api.Scope, string) (harness.Session, error)
}

// AuthorizeSystemDelegation re-reads the durable child and confirms its original
// source still belongs to the parent's active history. Both current permissions
// and the behavior assigned to that parent must authorize the exact reference.
func AuthorizeSystemDelegation(ctx context.Context, repo SystemSessionReader, agents registry.CurrentResolver, child harness.Session) (harness.Session, error) {
	deny := func() (harness.Session, error) { return harness.Session{}, api.ErrUnauthorizedForAgent }
	if nilStoreComponent(repo) || nilStoreComponent(agents) || child.ValidateIdentity() != nil || !api.IsSystemAgentID(child.AgentID) {
		return deny()
	}
	persisted, err := repo.Get(ctx, child.Owner, child.ID)
	if err != nil {
		return harness.Session{}, err
	}
	if persisted.Owner != child.Owner || persisted.DotID != child.DotID || persisted.AgentID != child.AgentID || persisted.SpecialistVersion != child.SpecialistVersion || persisted.ParentSessionID != child.ParentSessionID || persisted.SpawnedFromEventID != child.SpawnedFromEventID || persisted.AppID != child.AppID {
		return deny()
	}
	parent, err := AuthorizeProposedSystemDelegation(ctx, repo, agents, persisted)
	if err != nil {
		return harness.Session{}, err
	}
	target, err := registry.ResolveSession(ctx, agents, persisted.Owner, persisted.AgentID, persisted.ID, persisted.AgentVersion)
	if err != nil {
		return harness.Session{}, err
	}
	if target.Definition.ID != persisted.AgentID || target.Definition.Archetype != registry.TaskSpecialist || target.Version.Version != persisted.AgentVersion {
		return deny()
	}
	return parent, nil
}

// AuthorizeProposedSystemDelegation checks the source for a new child before
// it exists. Actual task admission repeats authorization under its write lock.
func AuthorizeProposedSystemDelegation(ctx context.Context, repo SystemSessionReader, agents registry.CurrentResolver, child harness.Session) (harness.Session, error) {
	deny := func() (harness.Session, error) { return harness.Session{}, api.ErrUnauthorizedForAgent }
	src, ok := repo.(interface {
		SystemDelegationSourceVisible(context.Context, api.Scope, string, string) (bool, error)
	})
	if !ok || nilStoreComponent(repo) || nilStoreComponent(agents) || child.ValidateIdentity() != nil || !api.IsSystemAgentID(child.AgentID) {
		return deny()
	}
	parent, err := repo.Get(ctx, child.Owner, child.ParentSessionID)
	if err != nil {
		return harness.Session{}, err
	}
	if parent.Owner != child.Owner || parent.DotID != child.DotID || parent.AppID != child.AppID || api.IsSystemAgentID(parent.AgentID) {
		return deny()
	}
	visible, err := src.SystemDelegationSourceVisible(ctx, child.Owner, parent.ID, child.SpawnedFromEventID)
	if err != nil {
		return harness.Session{}, err
	}
	if !visible {
		return deny()
	}
	current, err := agents.Resolve(ctx, parent.Owner, parent.AgentID, 0)
	if err != nil {
		return harness.Session{}, err
	}
	behavior, err := registry.ResolveSession(ctx, agents, parent.Owner, parent.AgentID, parent.ID, parent.AgentVersion)
	if err != nil {
		return harness.Session{}, err
	}
	for _, snap := range []registry.Snapshot{current, behavior} {
		if snap.Definition.ID != parent.AgentID || !registry.GrantsHandoff(snap.Version.HandoffAgentIDs, child.AgentID, child.SpecialistVersion) {
			return deny()
		}
	}
	return parent, nil
}
