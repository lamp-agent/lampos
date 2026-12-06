package store

import (
	"context"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

// The room's shared owner does not identify an individual business actor.
// A room participant has canonical ingress evidence; delegated task sessions
// retain the initiating participant in the durable child run.
func AuthorizeSessionParticipant(ctx context.Context, db any, room harness.Session) error {
	if cache, ok := db.(*Cached); ok {
		db = cache.Repository
	}
	source, ok := db.(interface {
		sessionParticipant(context.Context, harness.Session, api.Participant) (bool, error)
	})
	if !ok {
		return checkSessionParticipant(ctx, room, nil)
	}
	return checkSessionParticipant(ctx, room, source.sessionParticipant)
}

func checkSessionParticipant(ctx context.Context, room harness.Session, lookup func(context.Context, harness.Session, api.Participant) (bool, error)) error {
	if room.AppID == "" {
		if strings.HasPrefix(room.Owner.TenantID, "app.") {
			return api.ErrForbidden
		}
		return nil
	}
	p, ok := api.InitiatingParticipant(ctx)
	if !ok || !api.ValidExternalID(p.ActorID) || room.Owner.TenantID != "app."+room.AppID {
		return api.ErrForbidden
	}
	if p.ActorType == "" {
		p.ActorType = "HUMAN"
	}
	if p.ActorType != "HUMAN" && p.ActorType != "AGENT" && p.ActorType != "SYSTEM" {
		return api.ErrForbidden
	}
	if lookup == nil {
		return api.ErrForbidden
	}
	yes, err := lookup(ctx, room, p)
	if err != nil {
		return err
	}
	if !yes {
		return api.ErrForbidden
	}
	return nil
}

func (m *Memory) sessionParticipant(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessionParticipantLocked(ctx, room, actor)
}

func (m *Memory) sessionParticipantLocked(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
	h, err := m.find(room.Owner, room.ID)
	if err != nil {
		return false, err
	}
	matches := func(p *api.Participant) bool {
		return p != nil && p.ActorID == actor.ActorID && p.ActorType == actor.ActorType
	}
	if h.session.AppID != room.AppID {
		return false, nil
	}
	if h.session.ExternalSessionKey != "" {
		found := false
		h.visibleEvents(0, h.session.ActiveHead(), func(e harness.SessionEvent) bool {
			found = e.SourceSessionID == "" && e.Role == api.User && e.ExternalMessageID != "" && matches(e.Participant)
			return !found
		})
		return found, nil
	}
	if h.session.ParentSessionID != "" {
		for _, r := range m.runs {
			if r.Owner == room.Owner && r.SessionID == room.ID && r.ParentSessionID == room.ParentSessionID && matches(contentOf(r).Participant) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (p *Postgres) sessionParticipant(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
	return pgSessionParticipant(ctx, p.db, room, actor)
}

func pgSessionParticipant(ctx context.Context, db reader, room harness.Session, actor api.Participant) (bool, error) {
	var ok bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
 WHERE u.tenant_id=$1 AND u.subject=$2 AND s.id=$3 AND s.app_id=$4 AND s.status='ACTIVE' AND (
 (s.external_session_key IS NOT NULL AND EXISTS (SELECT 1 FROM session_events e WHERE e.session_id=s.id AND e.role='user' AND e.external_message_id IS NOT NULL AND e.participant->>'actor_id'=$5 AND e.participant->>'actor_type'=$6
 AND e.seq_no<=COALESCE(s.active_head_seq_no,s.last_seq_no) AND (e.seq_no>=s.tail_start_seq_no OR EXISTS (SELECT 1 FROM session_event_segments v WHERE v.view_session_id=s.id AND v.source_session_id=s.id AND e.seq_no BETWEEN v.first_seq AND v.last_seq))))
 OR (s.parent_session_id IS NOT NULL AND EXISTS (SELECT 1 FROM agent_runs r WHERE r.session_id=s.id AND r.parent_session_id=s.parent_session_id AND r.input#>>'{participant,actor_id}'=$5 AND r.input#>>'{participant,actor_type}'=$6))))`, tenantDigest(room.Owner.TenantID), room.Owner.UserID, room.ID, room.AppID, actor.ActorID, actor.ActorType).Scan(&ok)
	return ok, pgError(err)
}
