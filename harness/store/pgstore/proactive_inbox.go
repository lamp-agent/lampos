package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

var _ contracts.ProactiveInboxStore = (*Postgres)(nil)

// A scheduled account can be disconnected or rebound during inference.
// Serialize publication with those changes, including the canonical assistant
// event that shares this transaction. Regular cron runs have no snapshot.
func pgLockSnapshotPublication(ctx context.Context, tx *sql.Tx, r contracts.Run) error {
	var allowed bool
	err := tx.QueryRowContext(ctx, `SELECT r.input->>'snapshot_revision' IS NULL OR EXISTS (
		SELECT FROM trigger_firings f JOIN triggers t ON t.id=f.trigger_id
		JOIN user_oauth_connections c ON c.id=(t.snapshot->>'connection_id')::uuid
		WHERE f.run_id=r.id AND t.tenant_id=$2 AND t.user_id=$3 AND t.session_id=r.session_id
		 AND t.actor_type='HUMAN' AND t.actor_id=t.user_id AND t.kind='CRON'
		 AND t.status='ACTIVE' AND t.next_fire_at IS NOT NULL
		 AND t.revision::text=r.input->>'snapshot_revision'
		 AND t.snapshot->>'kind' IN ('gmail_unread_counts','google_calendar_next_24h')
		 AND c.user_id=r.user_id AND c.status='ACTIVE' AND c.provider='google'
		FOR SHARE OF t,c
	) FROM agent_runs r WHERE r.id=$1`, r.ID, r.Owner.TenantID, r.Owner.UserID).Scan(&allowed)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !allowed {
		return api.ErrForbidden
	}
	return pgError(err)
}

// The owner may cancel the stream after a firing was queued. Bind the
// publication to a consumed receipt and lock current authorization through
// the same transaction as the final message and private inbox item.
func pgLockGitHubNotification(ctx context.Context, tx *sql.Tx, r contracts.Run, i api.ProactiveInboxItem) error {
	if i.Status != api.InboxInfoOnly {
		return api.ErrForbidden
	}
	var allowed bool
	err := tx.QueryRowContext(ctx, `SELECT true
	 FROM agent_runs r JOIN trigger_firings f ON f.run_id=r.id
	 JOIN triggers t ON t.id=f.trigger_id AND t.session_id=r.session_id
	 JOIN trigger_event_buffer e ON e.trigger_id=t.id AND e.run_id=r.id
	 JOIN sessions s ON s.id=r.session_id AND s.agent_id=t.agent_id AND s.dot_id=r.dot_id
	 JOIN users u ON u.id=r.user_id
	 JOIN agent_definitions a ON a.id=s.agent_id
	 JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=a.id
	 LEFT JOIN users creator ON creator.id=a.owner_user_id
	 WHERE r.id=$1 AND t.tenant_id=$2 AND t.user_id=$3 AND t.agent_id=$4
	  AND t.status='ACTIVE' AND t.actor_type='HUMAN' AND t.actor_id=t.user_id
	  AND t.kind='EVENT_STREAM' AND t.hmac_secret_ref<>'' AND t.max_batch_size=1
	  AND t.revision::text=r.input->>'snapshot_revision'
	  AND e.external_event_id=$5 AND e.consumed_at IS NOT NULL AND e.batch_size=1
	  AND s.app_id IS NULL AND s.parent_session_id IS NULL AND s.status='ACTIVE'
	  AND u.subject=t.user_id AND u.tenant_id=sha256(convert_to(t.tenant_id,'UTF8'))
	  AND NOT u.erasing AND r.traffic_class='LIVE' AND b.enabled AND a.status='ACTIVE'
	  AND (a.visibility='SYSTEM' OR a.owner_user_id=u.id OR
	   a.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id AND NOT creator.erasing)
	 FOR SHARE OF t,a,b,u`, r.ID, r.Owner.TenantID, r.Owner.UserID, i.AgentID, i.SourceEvents[0]).Scan(&allowed)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	return pgError(err)
}

func pgInsertInbox(ctx context.Context, tx *sql.Tx, owner api.Scope, i api.ProactiveInboxItem) error {
	return insertInbox(ctx, tx, owner, i, nil)
}

func insertInbox(ctx context.Context, tx *sql.Tx, owner api.Scope, i api.ProactiveInboxItem, calendar *api.CalendarPrepBinding) error {
	var private any
	if calendar != nil {
		b, err := json.Marshal(calendar)
		if err != nil {
			return err
		}
		private = string(b)
	}
	events, err := json.Marshal(i.SourceEvents)
	if err != nil {
		return err
	}
	var expires any
	if !i.ExpiresAt.IsZero() {
		expires = i.ExpiresAt
	}
	// Keep the prompt apart from model-defined keys in the preview object.
	res, err := tx.ExecContext(ctx, `INSERT INTO proactive_inbox_items
		(tenant_id,user_id,item_id,session_id,source_run_id,agent_id,agent_version,title,summary,urgency,status,
		 action_kind,target_connector,target_account_label,draft_payload,source_events,action_hash,created_at,expires_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,
		 jsonb_build_object('foreground_prompt',$15::text,'preview',$16::jsonb) ||
          CASE WHEN $21::jsonb IS NOT NULL THEN jsonb_build_object('calendar',$21::jsonb) ELSE '{}'::jsonb END,
          $17,$18,$19,$20) ON CONFLICT (tenant_id,user_id,item_id) DO NOTHING`,
		owner.TenantID, owner.UserID, i.ItemID, i.SessionID, i.SourceRunID, i.AgentID, i.AgentVersion,
		i.Title, i.Summary, i.Urgency, i.Status, i.ActionKind, i.TargetConnector, i.TargetAccountLabel,
		i.ForegroundPrompt, string(i.DraftPayload), string(events), i.ActionHash, i.CreatedAt, expires, private)
	if err == nil && calendar == nil {
		n, e := res.RowsAffected()
		if e != nil {
			return e
		}
		if n != 1 {
			return api.ErrConflict
		}
	}
	return pgError(err)
}

// Project expiry at read time so filters and limits see the same snapshot.
const pgInboxStatus = `CASE
 WHEN status='PENDING_APPROVAL' AND expires_at <= statement_timestamp() THEN 'EXPIRED'
 WHEN status='PENDING_APPROVAL' AND action_kind='calendar_prep' AND NOT EXISTS (
    SELECT FROM triggers t
    JOIN user_oauth_connections o ON o.id=(t.snapshot->>'connection_id')::uuid AND o.status='ACTIVE'
    JOIN user_oauth_connections w ON w.id=(t.snapshot->>'prep_connection_id')::uuid AND w.status='ACTIVE'
    WHERE t.id=(draft_payload#>>'{calendar,trigger_id}')::uuid AND t.status='ACTIVE' AND t.next_fire_at IS NOT NULL
      AND t.revision::text=draft_payload#>>'{calendar,revision}'
      AND t.snapshot->>'kind'='google_calendar_prep'
 ) THEN 'EXPIRED'
 ELSE status END`

const pgInboxExecution = `CASE WHEN action_kind='calendar_prep' AND status='APPROVED' THEN
        COALESCE(draft_payload#>>'{calendar,outcome}',
            CASE WHEN EXISTS(SELECT FROM agent_runs r WHERE r.id=NULLIF(approval_run_id,'')::uuid AND r.status IN ('QUEUED','RUNNING')) THEN 'QUEUED'
            WHEN draft_payload#>>'{calendar,attempted}'='true' THEN 'UNCERTAIN'
            ELSE 'FAILED' END)
        ELSE '' END`

const pgInboxCols = `item_id,session_id,source_run_id,agent_id,agent_version,title,summary,urgency,` + pgInboxStatus + `,
	action_kind,target_connector,target_account_label,COALESCE(draft_payload->>'foreground_prompt',''),COALESCE(draft_payload->'preview','{}'::jsonb),
	source_events,action_hash,approval_run_id,created_at,expires_at,decided_at,` + pgInboxExecution

const pgInboxOwner = `tenant_id=$1 AND user_id=$2 AND EXISTS(SELECT 1 FROM users WHERE tenant_id=$3 AND subject=$2 AND NOT erasing)`

const pgInboxSelect = `SELECT ` + pgInboxCols + ` FROM proactive_inbox_items WHERE ` + pgInboxOwner

func scanInboxItem(row scanner) (api.ProactiveInboxItem, error) {
	var i api.ProactiveInboxItem
	var expires, decided sql.NullTime
	var draft, events []byte
	err := row.Scan(&i.ItemID, &i.SessionID, &i.SourceRunID, &i.AgentID, &i.AgentVersion, &i.Title,
		&i.Summary, &i.Urgency, &i.Status, &i.ActionKind, &i.TargetConnector, &i.TargetAccountLabel,
		&i.ForegroundPrompt, &draft, &events, &i.ActionHash, &i.ApprovalRunID, &i.CreatedAt, &expires, &decided, &i.ExecutionStatus)
	if err != nil {
		return api.ProactiveInboxItem{}, pgError(err)
	}
	i.ExpiresAt, i.DecidedAt, i.DraftPayload = expires.Time, decided.Time, draft
	if err := json.Unmarshal(events, &i.SourceEvents); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	return i, nil
}

func (p *Postgres) ListInbox(ctx context.Context, owner api.Scope, status string, limit int) ([]api.ProactiveInboxItem, error) {
	limit, err := contracts.InboxPage(owner, status, limit)
	if err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, pgInboxSelect+` AND ($4='' OR `+pgInboxStatus+`=$4)
		ORDER BY created_at DESC,item_id DESC LIMIT $5`, owner.TenantID, owner.UserID, contracts.TenantDigest(owner.TenantID), status, limit)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make([]api.ProactiveInboxItem, 0, limit)
	for rows.Next() {
		i, err := scanInboxItem(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, pgError(rows.Err())
}

func (p *Postgres) GetInboxItem(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	if err := owner.Validate(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	return scanInboxItem(p.db.QueryRowContext(ctx, pgInboxSelect+" AND item_id=$4", owner.TenantID, owner.UserID, contracts.TenantDigest(owner.TenantID), id))
}

func (p *Postgres) DismissInboxItem(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	if err := owner.Validate(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	if err := defcon.CheckWrite(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	i, err := scanInboxItem(p.db.QueryRowContext(ctx, `UPDATE proactive_inbox_items
		SET status='DISMISSED', decided_at=clock_timestamp() WHERE `+pgInboxOwner+` AND item_id=$4
		AND (status='INFO_ONLY' OR (status='PENDING_APPROVAL' AND expires_at > clock_timestamp()
		AND (`+pgInboxStatus+`)='PENDING_APPROVAL')) RETURNING `+pgInboxCols,
		owner.TenantID, owner.UserID, contracts.TenantDigest(owner.TenantID), id))
	if err == contracts.ErrNotFound {
		if _, err := p.GetInboxItem(ctx, owner, id); err != nil {
			return i, err
		}
		return i, api.ErrConflict
	}
	return i, err
}

func pgApproveInbox(ctx context.Context, tx *sql.Tx, r contracts.Run, in contracts.QueueContent) error {
	i, err := scanInboxItem(tx.QueryRowContext(ctx, pgInboxSelect+" AND item_id=$4 FOR UPDATE",
		r.Owner.TenantID, r.Owner.UserID, contracts.TenantDigest(r.Owner.TenantID), in.InboxApproval.ItemID))
	if err != nil {
		return err
	}
	if err := contracts.CheckInboxApproval(r, in, i); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE proactive_inbox_items SET status='APPROVED',
		approval_run_id=$4, decided_at=clock_timestamp() WHERE tenant_id=$1 AND user_id=$2 AND item_id=$3
		AND status='PENDING_APPROVAL' AND expires_at > clock_timestamp()`, r.Owner.TenantID, r.Owner.UserID, i.ItemID, r.ID)
	if err != nil {
		return pgError(err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return api.ErrConflict
	}
	return nil
}
