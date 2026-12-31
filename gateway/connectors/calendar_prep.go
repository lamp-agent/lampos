package connectors

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type prepGrant struct {
	api.CalendarPrepBinding
	connection string
	expired    bool
}

type calendarQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Recheck the actual trigger, both connection generations and the specific
// approval under the active user-turn lease. Only a server-created private
// envelope can satisfy this query, regardless of a model's draft contents.
func readPrepGrant(ctx context.Context, q calendarQuery, owner api.Scope, actor identity.Actor, item api.ProactiveInboxItem) (prepGrant, error) {
	var g prepGrant
	var raw, scopes []byte
	err := q.QueryRowContext(ctx, `SELECT i.draft_payload->'calendar',w.id,w.scopes,i.expires_at<=clock_timestamp()
    FROM proactive_inbox_items i JOIN agent_runs r ON r.id=NULLIF(i.approval_run_id,'')::uuid
    JOIN trigger_firings f ON f.run_id=i.source_run_id::uuid
    JOIN triggers t ON t.id=f.trigger_id AND t.id::text=i.draft_payload#>>'{calendar,trigger_id}'
    JOIN sessions s ON s.id=r.session_id AND s.id=t.session_id AND s.agent_id=i.agent_id
    JOIN users u ON u.id=r.user_id AND NOT u.erasing
    JOIN user_oauth_connections w ON w.user_id=u.id AND w.id=(t.snapshot->>'prep_connection_id')::uuid
    JOIN user_oauth_connections o ON o.user_id=u.id AND o.id=(t.snapshot->>'connection_id')::uuid
    WHERE i.tenant_id=$1 AND i.user_id=$2 AND i.item_id=$3 AND r.id=$4 AND r.lease_epoch=$5
      AND r.status='RUNNING' AND r.lease_expires_at>clock_timestamp() AND r.origin='USER_TURN' AND r.traffic_class='LIVE'
      AND r.session_id=$6 AND r.dot_id=$7 AND r.agent_version=$8 AND i.agent_id=$9
      AND i.session_id=s.id::text AND i.agent_version=r.agent_version AND s.app_id IS NULL AND s.parent_session_id IS NULL AND s.status='ACTIVE'
      AND i.action_hash=$10 AND i.status='APPROVED' AND i.action_kind='calendar_prep' AND i.target_connector='gcal'
      AND i.target_account_label=w.account_label AND w.provider='google' AND w.status='ACTIVE' AND o.provider='google' AND o.status='ACTIVE'
      AND u.tenant_id=sha256(convert_to(i.tenant_id,'UTF8')) AND u.subject=i.user_id
      AND t.tenant_id=i.tenant_id AND t.user_id=i.user_id AND t.agent_id=i.agent_id AND t.actor_type='HUMAN' AND t.actor_id=t.user_id
      AND t.status='ACTIVE' AND t.next_fire_at IS NOT NULL AND t.kind='CRON' AND t.snapshot->>'kind'='google_calendar_prep'
      AND t.revision::text=i.draft_payload#>>'{calendar,revision}'
    FOR SHARE OF r,t,o,w,s,u FOR UPDATE OF i`,
		owner.TenantID, owner.UserID, item.ItemID, actor.RunID, actor.LeaseEpoch, actor.SessionID, actor.DotID, actor.AgentVersion, actor.AgentID, item.ActionHash).Scan(&raw, &g.connection, &scopes, &g.expired)
	if errors.Is(err, sql.ErrNoRows) {
		return g, api.ErrForbidden
	}
	if err != nil {
		return g, connectorDBError(err)
	}
	var granted []string
	if json.Unmarshal(raw, &g.CalendarPrepBinding) != nil || json.Unmarshal(scopes, &granted) != nil || pulse.CalendarWriteScope(granted) == "" ||
		g.Outcome != "" || len(g.Calendar) != 64 || len(g.Instance) != 64 || len(g.BlockID) != 64 || item.ItemID != "prep-"+g.BlockID {
		return g, api.ErrForbidden
	}
	return g, nil
}

// Commit uncertainty before the only POST. A crash between these operations
// may leave no block at all. A successor may verify but never blindly reissue.
func (s *Vault) reservePrep(ctx context.Context, owner api.Scope, actor identity.Actor, item api.ProactiveInboxItem, g prepGrant) error {
	if err := defcon.CheckExternalTool(api.ExternalMutation); err != nil {
		return err
	}
	tx, err := s.storage.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := readPrepGrant(ctx, tx, owner, actor, item)
	if err != nil {
		return err
	}
	if current != g || current.expired || current.Attempted {
		return api.ErrConflict
	}
	res, err := tx.ExecContext(ctx, `UPDATE proactive_inbox_items
    SET draft_payload=jsonb_set(draft_payload,'{calendar,attempted}','true'::jsonb)
    WHERE tenant_id=$1 AND user_id=$2 AND item_id=$3 AND expires_at>clock_timestamp()
       AND EXISTS (SELECT FROM agent_runs r WHERE r.id=$4 AND r.lease_expires_at>clock_timestamp() AND r.lease_epoch=$5)`,
		owner.TenantID, owner.UserID, item.ItemID, actor.RunID, actor.LeaseEpoch)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return api.ErrConflict
	}
	return tx.Commit()
}

func (s *Vault) ExecuteCalendarPrep(ctx context.Context, item api.ProactiveInboxItem) (string, error) {
	owner, actor, err := identity.BoundPersonalRun(ctx, "tool:gcal_create_event", "tool:gcal_list_events")
	if err != nil || !authn.LiveTicketOwner(owner) || strings.HasPrefix(owner.TenantID, "app.") || harness.UntrustedInterop(ctx) ||
		!s.RuntimeEnabled() || !s.providers["google"].snapshotEndpoint() || item.ActionKind != api.CalendarPrep ||
		item.ApprovalRunID != actor.RunID || item.Status != api.InboxApproved {
		return "", api.ErrForbidden
	}
	var draft api.CalendarPrepDraft
	hash, err := api.InboxActionHash(owner, item)
	if err != nil || hash != item.ActionHash || json.Unmarshal(item.DraftPayload, &draft) != nil ||
		!draft.Start.Equal(draft.PrepEnd) || !draft.PrepStart.Add(api.PrepDuration).Equal(draft.Start) ||
		!draft.PrepStart.Truncate(time.Microsecond).Equal(item.ExpiresAt) {
		return "", api.ErrInvalid
	}
	g, err := readPrepGrant(ctx, s.storage.db, owner, actor, item)
	if err != nil {
		return "", err
	}
	if g.expired && !g.Attempted {
		return api.PrepStale, nil
	}
	tools := NewTools(s)
	op, ok := tools.lookup("gcal_create_event")
	if !ok {
		return "", api.ErrForbidden
	}
	req, err := tools.leaseRequest(ctx, owner, op, connectorArguments{ConnectionID: g.connection, AccountLabel: &item.TargetAccountLabel})
	if err != nil {
		return "", err
	}
	guard := func() error {
		if _, err := s.connectorLeasePolicy(ctx, req); err != nil {
			return err
		}
		live, err := readPrepGrant(ctx, s.storage.db, owner, actor, item)
		if err != nil {
			return err
		}
		if live.CalendarPrepBinding != g.CalendarPrepBinding || live.connection != g.connection {
			return api.ErrForbidden
		}
		return nil
	}
	result := api.PrepFailed
	if g.Attempted {
		result = api.PrepUncertain
	}
	err = s.leases.WithToken(ctx, req, func(ctx context.Context, token []byte) error {
		id, err := tools.calendarIdentity(ctx, token, owner, guard)
		if err != nil {
			return err
		}
		if id != g.Calendar {
			if !g.Attempted {
				result = api.PrepStale
			}
			return nil
		}
		if !g.Attempted {
			slots, err := tools.calendarWindow(ctx, token, id, draft.PrepStart, draft.Start.Add(time.Second), guard)
			if err != nil {
				return err
			}
			if reason := preparationBlocker(draft, g.Instance, slots); reason != "" {
				result = reason
				return nil
			}
			if err := guard(); err != nil {
				return err
			}
			if err := s.reservePrep(ctx, owner, actor, item, g); err != nil {
				return err
			}
			g.Attempted = true
			result = api.PrepUncertain
			// All arguments are derived from the exact owner-reviewed range.
			// No attendees, free text from the meeting, invitations or reminders.
			call := connectorCall{method: http.MethodPost, path: calendarEvents + "?sendUpdates=none&fields=id", body: prepEvent(g.BlockID, draft)}
			if err := guard(); err != nil {
				return err
			}
			if !time.Now().Before(draft.PrepStart) {
				return nil
			}
			raw, _ := tools.send(ctx, op, call, token)
			clear(raw)
		}
		// Also reconcile a lost POST response or duplicate-ID conflict. A 2xx
		// alone cannot prove the private block was created at the right time.
		if tools.confirmPrep(ctx, token, guard, g.BlockID, draft) && guard() == nil {
			result = api.PrepVerified
		}
		return nil
	})
	if err != nil && ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil && !g.Attempted {
		return "", err
	}
	return result, nil
}

func prepEvent(id string, d api.CalendarPrepDraft) map[string]any {
	return map[string]any{"id": id, "summary": "Meeting preparation", "visibility": "private", "transparency": "opaque",
		"start": map[string]time.Time{"dateTime": d.PrepStart}, "end": map[string]time.Time{"dateTime": d.PrepEnd},
		"extendedProperties": map[string]any{"private": map[string]string{"lamp_prep": id}}, "reminders": map[string]bool{"useDefault": false}}
}

func (c *Tools) confirmPrep(ctx context.Context, token []byte, guard func() error, id string, d api.CalendarPrepDraft) bool {
	var event struct {
		calendarEvent
		Visibility       string
		Attendees        []json.RawMessage
		AttendeesOmitted bool
		Recurrence       []string
		Reminders        struct {
			UseDefault bool
			Overrides  []json.RawMessage
		}
	}
	query := url.Values{"fields": {"id,status,start(dateTime),end(dateTime),visibility,transparency,attendees(self),attendeesOmitted,recurrence,recurringEventId,extendedProperties/private,reminders"}}
	if c.calendarRead(ctx, token, calendarEvents+"/"+id, query, guard, &event) != nil {
		return false
	}
	_, start, e1 := event.Start.parse()
	_, end, e2 := event.End.parse()
	return e1 == nil && e2 == nil && start.Equal(d.PrepStart) && end.Equal(d.PrepEnd) && event.ID == id && event.Status == "confirmed" &&
		event.Visibility == "private" && event.Transparency != "transparent" && len(event.Attendees) == 0 && !event.AttendeesOmitted &&
		len(event.Recurrence) == 0 && event.Series == "" && !event.Reminders.UseDefault && len(event.Reminders.Overrides) == 0 && event.Properties.Private["lamp_prep"] == id
}
