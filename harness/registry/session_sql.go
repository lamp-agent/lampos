package registry

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

func (p *Postgres) ResolveSession(ctx context.Context, o api.Scope, agent, sid string, expected int) (Snapshot, error) {
	return p.session(ctx, o, agent, sid, expected, false, false)
}
func (p *Postgres) RouteNewSession(ctx context.Context, o api.Scope, agent, sid string) (Snapshot, error) {
	return p.session(ctx, o, agent, sid, 0, true, false)
}

// RouteBusinessRoom is only for new external rooms. Delegated children use
// RouteNewSession and cannot enter a business canary through their parent.
func (p *Postgres) RouteBusinessRoom(ctx context.Context, o api.Scope, agent, sid string) (Snapshot, error) {
	return p.session(ctx, o, agent, sid, 0, true, true)
}

// RouteBusinessTurn resolves a new admission in an existing external room.
// ResolveSession continues to serve its current foreground run.
func (p *Postgres) RouteBusinessTurn(ctx context.Context, o api.Scope, agent, sid string) (Snapshot, error) {
	return p.session(ctx, o, agent, sid, 0, false, true)
}

func (p *Postgres) session(ctx context.Context, o api.Scope, agent, sid string, expected int, creating, externalRoom bool) (Snapshot, error) {
	if err := authorize(ctx, o); err != nil {
		return Snapshot{}, err
	}
	if base, pin, e := api.ParseAgentReference(agent); e == nil && api.IsSystemAgentID(base) {
		if sid == "" || expected < 0 || !creating && agent != base {
			return Snapshot{}, api.ErrInvalid
		}
		if creating {
			sid = ""
		}
		return pgPlatformSnapshot(ctx, p.db, o, base, sid, pin, expected)
	}
	if !api.ValidAgentID(agent) || sid == "" || expected < 0 {
		return Snapshot{}, api.ErrInvalid
	}
	// Bound both the session and the installed binding to the same physical
	// user row. The pin and current authorization come from one MVCC read.
	join := ` JOIN dots dot ON dot.user_id=b.user_id
      JOIN sessions s ON s.dot_id=dot.id AND s.agent_id=d.id AND s.id=$4::uuid
      LEFT JOIN agent_versions pin ON pin.agent_id=d.id AND NOT pin.rolled_back
          AND pin.version=CASE WHEN s.app_id IS NULL THEN s.evolution_version
            ELSE lamp_business_pin(s.id,s.agent_id,s.app_id,s.evolution_version,$5) END
          AND CASE WHEN s.app_id IS NULL THEN u.tenant_id=$1 ELSE lamp_business_session_authorized(s.id) END
          AND pin.lifecycle_state IN ('ACTIVE','ARCHIVED','CANARY') `
	args := []any{registryTenant(o), o.UserID, agent, sid}
	if creating {
		join = ` LEFT JOIN agent_versions pin ON pin.agent_id=d.id AND pin.lifecycle_state='CANARY' AND NOT pin.rolled_back
          AND pin.parent_version=d.latest_version AND (d.evolution_policy->>'enabled')::boolean AND $4<coalesce((d.evolution_policy->>'canary_traffic_pct')::int,10)
          AND CASE WHEN $5::text<>'' THEN
            lamp_business_canary_authorized($5,d.id,d.owner_user_id)
            AND EXISTS (SELECT FROM evolution_campaigns c WHERE c.agent_id=d.id AND c.status='CANARY_ACTIVE'
                AND c.business_app_id=$5 AND c.winner=pin.version AND c.suite_version IS NOT NULL
                AND c.enrollment_closed_at IS NULL)
          ELSE u.tenant_id=$1 AND NOT EXISTS (SELECT FROM evolution_campaigns c
               WHERE c.agent_id=d.id AND c.status='CANARY_ACTIVE' AND c.business_app_id IS NOT NULL)
          END `
		args[3] = CanaryBucket(o.UserID, sid)
		var app string
		if externalRoom {
			var ok bool
			if app, ok = strings.CutPrefix(o.TenantID, "app."); !ok || app == "" {
				return Snapshot{}, api.ErrForbidden
			}
		}
		args = append(args, app)
	} else {
		args = append(args, externalRoom)
	}
	var s Snapshot
	var active, binding, pinned []byte
	var live bool
	visibility, args := executionDefinition(o, args)
	err := p.db.QueryRowContext(ctx, `SELECT `+definitionColumns+`,to_jsonb(v),to_jsonb(b),to_jsonb(pin),coalesce(pin.lifecycle_state='CANARY' AND pin.parent_version=d.latest_version,false)`+definitionFrom+
		` JOIN user_agent_bindings b ON b.agent_id=d.id AND b.user_id=(`+ownerQuery+`) AND b.enabled
           JOIN agent_versions v ON v.agent_id=d.id AND v.version=d.latest_version `+join+
		` WHERE d.id=$3 AND `+visibility, args...).Scan(append(definitionFields(&s.Definition), &active, &binding, &pinned, &live)...)
	if err != nil {
		return Snapshot{}, registryPGError(err)
	}
	if err = json.Unmarshal(active, &s.Version); err != nil {
		return Snapshot{}, err
	}
	if err = json.Unmarshal(binding, &s.Binding); err != nil {
		return Snapshot{}, err
	}
	return projectSession(s, pinned, live, expected)
}
