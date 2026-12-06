package store

import (
	"context"
	"encoding/json"
	"reflect"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
)

func grantedByBoth(active, behavior []byte, child harness.Session) bool {
	for _, raw := range [][]byte{active, behavior} {
		var grants []string
		if json.Unmarshal(raw, &grants) != nil || !registry.GrantsHandoff(grants, child.AgentID, child.SpecialistVersion) {
			return false
		}
	}
	return true
}

func nilStoreComponent(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	return r.Kind() == reflect.Ptr && r.IsNil()
}

type systemSessionReader interface {
	Get(context.Context, api.Scope, string) (harness.Session, error)
}

// AuthorizeSystemDelegation re-reads the durable child and confirms its original
// source still belongs to the parent's active history. Both current permissions
// and the behavior assigned to that parent must authorize the exact reference.
func AuthorizeSystemDelegation(ctx context.Context, repo systemSessionReader, agents registry.CurrentResolver, child harness.Session) (harness.Session, error) {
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
func AuthorizeProposedSystemDelegation(ctx context.Context, repo systemSessionReader, agents registry.CurrentResolver, child harness.Session) (harness.Session, error) {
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
func (m *Memory) SystemDelegationSourceVisible(ctx context.Context, o api.Scope, sid, eid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.systemSourceVisibleLocked(o, sid, eid)
}
func (m *Memory) systemSourceVisibleLocked(o api.Scope, sid, eid string) (bool, error) {
	h, err := m.find(o, sid)
	if err != nil {
		return false, err
	}
	e, ok := m.byEvent[eid]
	return ok && e.SessionID == sid && e.DotID == h.session.DotID && e.Owner == o && h.includes(h.session.ActiveHead(), e.Seq), nil
}
func (p *Postgres) SystemDelegationSourceVisible(ctx context.Context, o api.Scope, sid, eid string) (bool, error) {
	if !validID(sid) || !validID(eid) {
		return false, ErrNotFound
	}
	if err := o.Validate(); err != nil {
		return false, err
	}
	ownership := `p.dot_id=(SELECT d.id FROM dots d JOIN users u ON u.id=d.user_id WHERE u.tenant_id=? AND u.subject=? AND NOT u.erasing)`
	args := []any{sid, eid, tenantDigest(o.TenantID), o.UserID}
	var visible bool
	err := p.db.QueryRowContext(ctx, bindTimelineQuery(`SELECT EXISTS(SELECT 1 FROM sessions p JOIN session_events e ON e.session_id=p.id
 WHERE p.id=@ AND e.id=@ AND `+ownership+` AND p.status='ACTIVE' AND e.seq_no<=COALESCE(p.active_head_seq_no,p.last_seq_no)
 AND (e.seq_no>=p.tail_start_seq_no OR EXISTS(SELECT 1 FROM session_event_segments seg
   WHERE seg.view_session_id=p.id AND seg.source_session_id=p.id AND e.seq_no BETWEEN seg.first_seq AND seg.last_seq)))`), args...).Scan(&visible)
	return visible, pgError(err)
}
