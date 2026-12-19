package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// agentSelection is read under the publishing and binding row locks that
// serialize session admission with publication. The requesting owner is resolved
// from authenticated tenant/subject, never a client-supplied database UUID.
type agentSelection struct {
	archetype string
	version   int
	primary   sql.NullString
}

func pgSelectAgent(ctx context.Context, tx *sql.Tx, owner api.Scope, agent string) (agentSelection, error) {
	var out agentSelection
	var user string
	err := tx.QueryRowContext(ctx, `SELECT me.id, d.archetype,d.latest_version
FROM users me JOIN agent_definitions d ON d.id=$3
LEFT JOIN users creator ON creator.id=d.owner_user_id
WHERE me.tenant_id=$1 AND me.subject=$2 AND d.status='ACTIVE'
AND ((d.visibility IN ('SYSTEM','PUBLIC_PLATFORM') AND d.owner_user_id IS NULL) OR d.owner_user_id=me.id
OR (d.visibility='PUBLIC' AND creator.tenant_id=me.tenant_id))
FOR SHARE OF d`, contracts.TenantDigest(owner.TenantID), owner.UserID, agent).Scan(&user, &out.archetype, &out.version)
	if errors.Is(err, sql.ErrNoRows) {
		return out, registry.ErrUnauthorizedForAgent
	}
	if err != nil {
		return out, pgError(err)
	}
	if api.IsSystemAgentID(agent) {
		return out, nil
	}
	var enabled bool
	err = tx.QueryRowContext(ctx, `SELECT primary_session_id,enabled FROM user_agent_bindings
WHERE user_id=$1 AND agent_id=$2 FOR UPDATE`, user, agent).Scan(&out.primary, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return out, registry.ErrUnauthorizedForAgent
	}
	if err != nil {
		return out, pgError(err)
	}
	if !enabled {
		return out, registry.ErrUnauthorizedForAgent
	}
	return out, nil
}

func pgOpenAgentSession(ctx context.Context, tx *sql.Tx, dot harness.Dot, user, agent, title, desired string) (harness.Session, error) {
	selected, err := pgSelectAgent(ctx, tx, dot.Owner, agent)
	if err != nil {
		return harness.Session{}, err
	}
	if selected.archetype == registry.TaskSpecialist {
		if desired != "" {
			prior, e := pgSession(ctx, tx, dot.Owner, desired, "")
			if e == nil {
				if prior.AgentID != agent || prior.Kind != harness.Task || prior.ParentSessionID != "" || prior.ForkedFromSessionID != "" {
					return harness.Session{}, api.ErrConflict
				}
				return prior, nil
			}
			if !errors.Is(e, contracts.ErrNotFound) {
				return harness.Session{}, e
			}
		} else {
			desired = contracts.NewID()
		}
		if err := reserveSessionID(ctx, tx, dot.ID, desired); err != nil {
			return harness.Session{}, err
		}
		var id string
		err = tx.QueryRowContext(ctx, `INSERT INTO sessions(id,dot_id,kind,title,agent_id)
VALUES($4,$1,'TASK_SUBSESSION',$2,$3) RETURNING id`, dot.ID, title, agent, desired).Scan(&id)
		if err != nil {
			return harness.Session{}, pgError(err)
		}
		return pgSession(ctx, tx, dot.Owner, id, "")
	}
	if selected.archetype != registry.Companion {
		return harness.Session{}, registry.ErrUnauthorizedForAgent
	}
	if selected.primary.Valid {
		s, err := pgSession(ctx, tx, dot.Owner, selected.primary.String, "")
		if err != nil {
			return harness.Session{}, err
		}
		if s.Kind != harness.Primary || s.AgentID != agent {
			return harness.Session{}, api.ErrConflict
		}
		return s, nil
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO sessions(dot_id,kind,agent_id)
VALUES($1,'PRIMARY_DOT',$2) ON CONFLICT(dot_id,agent_id) WHERE kind='PRIMARY_DOT' DO NOTHING`, dot.ID, agent)
	if err != nil {
		return harness.Session{}, pgError(err)
	}
	s, err := scanSession(tx.QueryRowContext(ctx, pgSessions+" AND kind='PRIMARY_DOT' AND s.agent_id=$3", contracts.TenantDigest(dot.Owner.TenantID), dot.Owner.UserID, agent), dot.Owner)
	if err != nil {
		return s, pgError(err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE user_agent_bindings SET primary_session_id=$3,updated_at=now() WHERE user_id=$1 AND agent_id=$2`, user, agent, s.ID)
	return s, pgError(err)
}

func (p *Postgres) OpenAgentSession(ctx context.Context, o api.Scope, agent, title string, requestSessionID ...string) (harness.Session, error) {
	desired, err := contracts.RequestedSessionID(requestSessionID)
	if err != nil {
		return harness.Session{}, err
	}
	if api.IsSystemAgentID(agent) {
		return harness.Session{}, api.ErrUnauthorizedForAgent
	}
	if !api.ValidAgentID(agent) {
		return harness.Session{}, api.ErrInvalid
	}
	if err := contracts.ValidateTitle(title, true); err != nil {
		return harness.Session{}, err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return harness.Session{}, err
	}
	defer tx.Rollback()
	dot, s, err := EnsurePostgresDotTx(ctx, tx, o)
	if err != nil {
		return s, err
	}
	if agent != harness.DefaultAgentID {
		var user string
		err = tx.QueryRowContext(ctx, "SELECT user_id FROM dots WHERE id=$1", dot.ID).Scan(&user)
		if err != nil {
			return harness.Session{}, pgError(err)
		}
		s, err = pgOpenAgentSession(ctx, tx, dot, user, agent, title, desired)
		if err != nil {
			return s, err
		}
	}
	return s, pgError(tx.Commit())
}

func pgCheckTaskAgent(ctx context.Context, tx *sql.Tx, s harness.Session) error {
	if s.ParentSessionID != "" {
		parent, err := pgSession(ctx, tx, s.Owner, s.ParentSessionID, " FOR SHARE")
		if err != nil {
			return err
		}
		if parent.DotID != s.DotID || parent.AppID != s.AppID {
			return contracts.ErrNotFound
		}
		if err := timelineWriteAllowed(ctx, tx, parent.ID); err != nil {
			return err
		}
		if parent.LineageRevision != 0 {
			// The parent/source FK protects physical provenance. A rewound
			// parent also requires membership in its currently visible spans.
			var visible bool
			err := tx.QueryRowContext(ctx, pgLineageSpans+" SELECT EXISTS(SELECT 1"+pgVisibleFrom+
				" WHERE e.session_id=$1 AND e.id=$2 AND e.seq_no<=$3)", parent.ID, s.SpawnedFromEventID, parent.ActiveHead()).Scan(&visible)
			if err != nil {
				return pgError(err)
			}
			if !visible {
				return contracts.ErrNotFound
			}
		}
		if api.IsSystemAgentID(parent.AgentID) {
			return registry.ErrUnauthorizedForAgent
		}
		if s.AppID != "" {
			target := s.AgentID
			if api.IsSystemAgentID(target) {
				target = parent.AgentID
			}
			var allowed bool
			err = tx.QueryRowContext(ctx, "SELECT status='ACTIVE' AND allowed_agent_ids ? $2 FROM tenant_apps WHERE id=$1 FOR SHARE", s.AppID, target).Scan(&allowed)
			if err != nil {
				return pgError(err)
			}
			if !allowed {
				return api.ErrUnauthorizedForAgent
			}
		}
		source, err := pgSelectAgent(ctx, tx, s.Owner, parent.AgentID)
		if err != nil {
			return err
		}
		if s.AgentID == parent.AgentID {
			return nil
		}
		var active, behavior []byte
		err = tx.QueryRowContext(ctx, `SELECT active.handoff_agent_ids, COALESCE(pin.handoff_agent_ids,active.handoff_agent_ids)
			FROM sessions s JOIN agent_versions active ON active.agent_id=s.agent_id AND active.version=$2`+sessionPinJoin+`
			WHERE s.agent_id=$1 AND s.id=$3`, parent.AgentID, source.version, parent.ID).Scan(&active, &behavior)
		if err != nil {
			return pgError(err)
		}
		if !grantedByBoth(active, behavior, s) {
			return registry.ErrUnauthorizedForAgent
		}
	}
	selected, err := pgSelectAgent(ctx, tx, s.Owner, s.AgentID)
	if err != nil {
		return err
	}
	if s.ParentSessionID != "" && selected.archetype != registry.TaskSpecialist {
		return registry.ErrUnauthorizedForAgent
	}
	return nil
}

// AgentRegistry uses the same database and authenticated owner mapping as the
// session repository, including test and eval schemas with a private search path.
func (p *Postgres) AgentRegistry() *registry.Postgres { return registry.NewPostgres(p.db) }

func grantedByBoth(active, behavior []byte, child harness.Session) bool {
	for _, raw := range [][]byte{active, behavior} {
		var grants []string
		if json.Unmarshal(raw, &grants) != nil || !registry.GrantsHandoff(grants, child.AgentID, child.SpecialistVersion) {
			return false
		}
	}
	return true
}

func (p *Postgres) SystemDelegationSourceVisible(ctx context.Context, o api.Scope, sid, eid string) (bool, error) {
	if !contracts.ValidID(sid) || !contracts.ValidID(eid) {
		return false, contracts.ErrNotFound
	}
	if err := o.Validate(); err != nil {
		return false, err
	}
	ownership := `p.dot_id=(SELECT d.id FROM dots d JOIN users u ON u.id=d.user_id WHERE u.tenant_id=? AND u.subject=? AND NOT u.erasing)`
	args := []any{sid, eid, contracts.TenantDigest(o.TenantID), o.UserID}
	var visible bool
	err := p.db.QueryRowContext(ctx, bindTimelineQuery(`SELECT EXISTS(SELECT 1 FROM sessions p JOIN session_events e ON e.session_id=p.id
 WHERE p.id=@ AND e.id=@ AND `+ownership+` AND p.status='ACTIVE' AND e.seq_no<=COALESCE(p.active_head_seq_no,p.last_seq_no)
 AND (e.seq_no>=p.tail_start_seq_no OR EXISTS(SELECT 1 FROM session_event_segments seg
   WHERE seg.view_session_id=p.id AND seg.source_session_id=p.id AND e.seq_no BETWEEN seg.first_seq AND seg.last_seq)))`), args...).Scan(&visible)
	return visible, pgError(err)
}
