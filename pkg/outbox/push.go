package outbox

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

// PushTask is resolved by the authenticated A2A backend. ScopeKey includes
// the tenant, owner, app, participant type and ID, Agent and protocol.
type PushTask struct{ ScopeKey, TaskID, RunID, SessionID string }

// Both registration and delivery require the original authorized task and
// a currently visible, installed Agent. The caller may have removed the
// installation, archived or rewound a session, or disabled the app since
// enqueue. As in interopActiveTurn, a branch must still contain the latest
// committed local event of the turn. For a quarantined business run use
// the canonical ingress event, as the run input may no longer be readable.
const pushAccess = ` FROM interop_tasks t
	JOIN agent_runs r ON r.id=t.run_id AND r.session_id=t.session_id
	 AND r.tenant_subject=convert_to(t.tenant_id,'UTF8')
	JOIN users u ON u.id=r.user_id AND u.tenant_id=sha256(r.tenant_subject) AND u.subject=t.user_id AND NOT u.erasing
	JOIN sessions s ON s.id=r.session_id AND s.dot_id=r.dot_id AND s.agent_id=t.agent_id AND s.status='ACTIVE'
	 AND COALESCE(s.app_id,'')=t.app_id
	JOIN agent_definitions d ON d.id=s.agent_id AND d.status='ACTIVE'
	 AND d.interop_config @> '{"a2a_enabled":true}'::jsonb
	JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=d.id AND b.enabled
	LEFT JOIN users creator ON creator.id=d.owner_user_id
	LEFT JOIN tenant_apps a ON a.id=s.app_id
	CROSS JOIN LATERAL (SELECT CASE WHEN s.lineage_revision>0 OR s.active_head_seq_no IS NOT NULL
		THEN greatest(0,r.origin_event_seq,(r.checkpoint->>'OriginSeq')::bigint,
			(r.checkpoint#>>'{WindowSeqs,-1}')::bigint) ELSE 0 END AS seq) turn
`

const pushAllowed = ` t.protocol='a2a'
	AND r.origin='USER_TURN' AND r.run_kind='TURN'
	AND (turn.seq=0 OR (turn.seq<=COALESCE(s.active_head_seq_no,s.last_seq_no)
		AND EXISTS (SELECT FROM session_events e WHERE e.session_id=s.id AND e.seq_no=turn.seq)
		AND (turn.seq>=s.tail_start_seq_no OR EXISTS (SELECT FROM session_event_segments v
			WHERE v.view_session_id=s.id AND v.source_session_id=s.id AND turn.seq BETWEEN v.first_seq AND v.last_seq))))
	AND (d.visibility='SYSTEM' OR creator.id=u.id OR (d.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id))
	AND ((t.app_id='' AND t.tenant_id NOT LIKE 'app.%') OR (
		t.tenant_id='app.'||a.id AND a.status='ACTIVE' AND a.allowed_agent_ids ? t.agent_id
		AND (a.interop_config IS NULL OR a.interop_config @> '{"a2a_enabled":true}'::jsonb)
		AND (r.status='QUARANTINED_POISON_PILL' OR (r.input#>>'{participant,actor_id}'=t.actor_id AND r.input#>>'{participant,actor_type}'=t.actor_type))
		AND EXISTS (SELECT FROM session_events e WHERE e.session_id=s.id AND e.seq_no=r.origin_event_seq
			AND e.external_message_id=r.trigger_external_message_id AND e.role='user'
			AND e.participant->>'actor_id'=t.actor_id AND e.participant->>'actor_type'=t.actor_type
			AND e.seq_no<=COALESCE(s.active_head_seq_no,s.last_seq_no) AND (e.seq_no>=s.tail_start_seq_no
				OR EXISTS (SELECT FROM session_event_segments v WHERE v.view_session_id=s.id AND v.source_session_id=s.id
					AND e.seq_no BETWEEN v.first_seq AND v.last_seq)))))
`

const pushMatch = ` AND t.scope_key=$1 AND t.task_id=$2 AND t.run_id=$3 AND t.session_id=$4
	AND ($5::text='' OR (t.tenant_id=$5 AND t.user_id=$6)) `
const pushJoin = ` JOIN a2a_push_configs p ON p.run_id=t.run_id AND p.session_id=t.session_id
	 AND p.scope_key=t.scope_key AND p.task_id=t.task_id `

// PushEndpoint does not select the signing key. No configured destination
// returns an empty endpoint, whereas an inaccessible task is forbidden.
func (p Postgres) PushEndpoint(ctx context.Context, t PushTask) (string, error) {
	var endpoint string
	scope, _ := traffic.FromContext(ctx)
	err := p.DB.QueryRowContext(ctx, `SELECT COALESCE(p.endpoint,'')`+pushAccess+` LEFT`+pushJoin+` WHERE `+pushAllowed+pushMatch,
		t.ScopeKey, t.TaskID, t.RunID, t.SessionID, scope.TenantID, scope.UserID).Scan(&endpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return "", api.ErrForbidden
	}
	return endpoint, err
}

// SetPush installs or rotates one subscription. A nil key with an empty
// endpoint explicitly removes it, invalidating previously queued claims.
func (p Postgres) SetPush(ctx context.Context, t PushTask, endpoint string, key []byte) error {
	scope, _ := traffic.FromContext(ctx)
	remove := endpoint == "" && key == nil
	if !remove {
		if len(key) < 32 || len(key) > 256 {
			return api.ErrInvalid
		}
		for _, b := range key {
			if b < 0x21 || b > 0x7e {
				return api.ErrInvalid
			}
		}
		// The task and its compartment are immutable. Check them before DNS
		// and recheck all mutable permissions under the run lock below.
		var class traffic.Class
		err := p.DB.QueryRowContext(ctx, `SELECT r.traffic_class`+pushAccess+` WHERE `+pushAllowed+pushMatch,
			t.ScopeKey, t.TaskID, t.RunID, t.SessionID, scope.TenantID, scope.UserID).Scan(&class)
		if errors.Is(err, sql.ErrNoRows) {
			return api.ErrForbidden
		}
		if err != nil {
			return err
		}
		switch class {
		case traffic.DrillShadow:
			// Only the subscription identity enters the internal sink. Even
			// resolving the supplied hostname would disclose drill traffic.
			_, err = pushURL(endpoint)
		case traffic.Live:
			err = (SafeHTTPClient{}).Validate(ctx, endpoint)
		default:
			return api.ErrForbidden
		}
		if err != nil {
			return err
		}
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var locked bool
	err = tx.QueryRowContext(ctx, `SELECT true`+pushAccess+` WHERE `+pushAllowed+pushMatch+`FOR UPDATE OF r`,
		t.ScopeKey, t.TaskID, t.RunID, t.SessionID, scope.TenantID, scope.UserID).Scan(&locked)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err != nil {
		return err
	}
	if remove {
		if _, err = tx.ExecContext(ctx, `DELETE FROM a2a_push_configs WHERE scope_key=$1 AND task_id=$2 AND run_id=$3 AND session_id=$4`,
			t.ScopeKey, t.TaskID, t.RunID, t.SessionID); err != nil {
			return err
		}
		return tx.Commit()
	}
	// The run lock serializes registration with completion and other registrations.
	// Compare authenticated plaintext so a retry keeps the same push generation.
	var old []byte
	err = tx.QueryRowContext(ctx, `SELECT signing_key FROM a2a_push_configs WHERE run_id=$1 AND endpoint=$2
        AND scope_key=$3 AND task_id=$4 AND session_id=$5`, t.RunID, endpoint, t.ScopeKey, t.TaskID, t.SessionID).Scan(&old)
	if err == nil {
		plain, err := p.openKey(ctx, pushField, t.RunID, endpoint, old)
		if err != nil {
			return err
		}
		same := subtle.ConstantTimeCompare(plain, key) == 1
		clear(plain)
		if same {
			return tx.Commit()
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	sealed, err := p.sealKey(ctx, pushField, t.RunID, endpoint, key)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO a2a_push_configs AS p(scope_key,task_id,run_id,session_id,endpoint,signing_key)
		VALUES ($1,$2,$3,$4,$5,$6)
		ON CONFLICT(run_id) DO UPDATE SET endpoint=excluded.endpoint, signing_key=excluded.signing_key, push_id=gen_random_uuid()
		WHERE p.scope_key=excluded.scope_key AND p.task_id=excluded.task_id AND p.session_id=excluded.session_id`,
		t.ScopeKey, t.TaskID, t.RunID, t.SessionID, endpoint, sealed)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	// Registration and task completion serialize on r. A repeated identical
	// request leaves its generation and any previously committed event alone.
	if n == 1 {
		if _, err = tx.ExecContext(ctx, `SELECT lamp_enqueue_a2a_push(r) FROM agent_runs r WHERE r.id=$1 AND r.session_id=$2`, t.RunID, t.SessionID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p Postgres) resolvePush(ctx context.Context, c Claim) (string, []byte, bool, error) {
	if scope, ok := traffic.FromContext(ctx); ok && scope.Class == traffic.DrillShadow {
		return "", nil, false, traffic.ErrChaosOnRealUserForbidden
	}
	var endpoint string
	var key []byte
	err := p.DB.QueryRowContext(ctx, `SELECT p.endpoint,p.signing_key`+pushAccess+pushJoin+` WHERE `+pushAllowed+
		` AND p.push_id=$1 AND p.run_id=$2 AND p.session_id=$3 AND t.agent_id=$4 AND t.app_id=$5
		AND EXISTS (SELECT FROM outbox_events e WHERE e.event_id=$6 AND e.a2a_push_id=p.push_id
			AND e.traffic_class='LIVE' AND r.traffic_class='LIVE'
			AND e.state='IN_FLIGHT' AND e.attempts=$7 AND e.available_at>statement_timestamp())`,
		c.PushID, c.RunID, c.SessionID, c.AgentID, c.AppID, c.ID, c.Attempt).Scan(&endpoint, &key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	plain, err := p.openKey(ctx, pushField, c.RunID, endpoint, key)
	return endpoint, plain, err == nil, err
}
