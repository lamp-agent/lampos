package pgstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// A restored pre-erasure user row may still look active. Use the same
// identity digest as lamp_check_erased_subject without acquiring its
// exclusive bootstrap lock for an already provisioned owner.
const pgNoErasure = `NOT EXISTS (SELECT FROM erasure_jobs WHERE owner_hash=sha256(u.tenant_id || convert_to(u.subject,'UTF8')))`

// EnsureExternalDot avoids running the entire bootstrap transaction for
// each fresh room of an existing app owner. Even an INSERT ON CONFLICT
// invokes the erasure bootstrap trigger and serializes on the subject.
// This read is only a provisioning hint. The registry still resolves the
// requested Agent and Ingress fences its grant and owner before committing.
func (p *Postgres) EnsureExternalDot(ctx context.Context, o api.Scope) (harness.Dot, error) {
	if err := o.Validate(); err != nil {
		return harness.Dot{}, err
	}
	if _, err := traffic.ForRequest(ctx, o.TenantID, o.UserID); err != nil {
		return harness.Dot{}, err
	}
	app, ok := strings.CutPrefix(o.TenantID, "app.")
	if !ok || app == "" {
		return harness.Dot{}, api.ErrForbidden
	}
	var id string
	err := p.db.QueryRowContext(ctx, `SELECT d.id FROM users u
		JOIN tenant_apps app ON app.id=$3 AND app.data_region=u.data_region AND app.status='ACTIVE'
		JOIN dots d ON d.user_id=u.id
		JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id='dot-default' AND b.enabled
		JOIN agent_definitions a ON a.id=b.agent_id AND a.status='ACTIVE' AND a.archetype='COMPANION'
			AND a.owner_user_id IS NULL AND a.visibility='SYSTEM'
		JOIN agent_versions v ON v.agent_id=a.id AND v.version=a.latest_version AND v.lifecycle_state='ACTIVE' AND NOT v.rolled_back
		JOIN sessions s ON s.id=b.primary_session_id AND s.dot_id=d.id AND s.agent_id=b.agent_id
			AND s.kind='PRIMARY_DOT' AND s.status='ACTIVE'
		WHERE u.tenant_id=$1 AND u.subject=$2 AND u.tenant_subject=$4 AND NOT u.erasing
		AND `+pgNoErasure,
		contracts.TenantDigest(o.TenantID), o.UserID, app, []byte(o.TenantID)).Scan(&id)
	if err == nil {
		return harness.Dot{Owner: o, ID: id}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return harness.Dot{}, pgError(err)
	}
	dot, _, err := p.EnsureDot(ctx, o)
	return dot, err
}

func participantJSON(p *api.Participant) any {
	if p == nil {
		return nil
	}
	b, _ := json.Marshal(p)
	return string(b)
}

// Committed receipts remain readable while the run owns its writer lease.
// Bind lookup and current authorization to the same database snapshot.
func (p *Postgres) LookupIngressReceipt(ctx context.Context, m contracts.ExternalMessage) (contracts.IngressReceipt, bool, error) {
	if err := m.Normalize(); err != nil {
		return contracts.IngressReceipt{}, false, err
	}
	var rec contracts.IngressReceipt
	var hash []byte
	var topology string
	err := p.db.QueryRowContext(ctx, `SELECT s.id,e.id,e.seq_no,COALESCE(q.run_id::text,''),q.delivery_mode,q.request_hash,s.topology
		FROM external_message_receipts q JOIN session_events e USING(session_id,external_message_id)
		JOIN sessions s ON s.id=q.session_id JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
		JOIN tenant_apps app ON app.id=s.app_id JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id
		JOIN agent_definitions a ON a.id=s.agent_id LEFT JOIN users creator ON creator.id=a.owner_user_id
		WHERE q.session_id=$1 AND q.external_message_id=$2 AND u.tenant_id=$3 AND u.subject=$4
		AND s.status='ACTIVE' AND s.external_session_key IS NOT NULL AND s.app_id=$5 AND s.agent_id=$6
		AND app.status='ACTIVE' AND app.allowed_agent_ids ? s.agent_id AND b.enabled AND a.status='ACTIVE'
		AND ((a.visibility='SYSTEM' AND a.owner_user_id IS NULL) OR a.owner_user_id=u.id OR (a.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id)
			OR lamp_business_agent_authorized(s.app_id,a.id,a.owner_user_id))`,
		m.SessionID, m.ExternalMessageID, contracts.TenantDigest(m.Owner.TenantID), m.Owner.UserID, m.AppID, m.AgentID).
		Scan(&rec.SessionID, &rec.EventID, &rec.Seq, &rec.RunID, &rec.DeliveryMode, &hash, &topology)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.IngressReceipt{}, false, nil
	}
	if err != nil {
		return contracts.IngressReceipt{}, false, pgError(err)
	}
	expected := m.Digest()
	if !bytes.Equal(hash, expected[:]) || m.Topology != "" && m.Topology != topology {
		return contracts.IngressReceipt{}, false, api.ErrConflict
	}
	rec.Duplicate = true
	return rec, true, nil
}

// Ingress serializes one room and commits the canonical message, optional
// queued run and retry receipt together. An ambiguous commit can be retried
// from any replica using the business message ID.
func (p *Postgres) Ingress(ctx context.Context, m contracts.ExternalMessage) (contracts.IngressReceipt, error) {
	if err := m.Normalize(); err != nil {
		return contracts.IngressReceipt{}, err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return contracts.IngressReceipt{}, err
	}
	defer tx.Rollback()
	var allowed bool
	var region string
	err = tx.QueryRowContext(ctx, `SELECT status='ACTIVE' AND allowed_agent_ids ? $2,data_region FROM tenant_apps WHERE id=$1 FOR SHARE`, m.AppID, m.AgentID).Scan(&allowed, &region)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return contracts.IngressReceipt{}, pgError(err)
	}
	if !allowed {
		return contracts.IngressReceipt{}, api.ErrForbidden
	}
	if m.UpsertSession {
		// Recheck the region under the app lock. Keep the existing bootstrap
		// lock order on a miss. The insert trigger takes the owner key-share
		// lock and the binding/publication fence follows the room lock.
		var dotID string
		err = tx.QueryRowContext(ctx, pgOwnedDot+" AND u.data_region=$3 AND "+pgNoErasure,
			contracts.TenantDigest(m.Owner.TenantID), m.Owner.UserID, region).Scan(&dotID)
		if errors.Is(err, sql.ErrNoRows) {
			d, _, e := EnsurePostgresDotTx(ctx, tx, m.Owner)
			if e != nil {
				return contracts.IngressReceipt{}, e
			}
			dotID = d.ID
		} else if err != nil {
			return contracts.IngressReceipt{}, pgError(err)
		}
		topology := m.Topology
		if topology == "" {
			topology = "DIRECT"
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO sessions(id,dot_id,kind,agent_id,app_id,external_session_key,topology)
			VALUES($1,$2,'TASK_SUBSESSION',$3,$4,$5,$6) ON CONFLICT(app_id,agent_id,external_session_key) DO NOTHING`, m.SessionID, dotID, m.AgentID, m.AppID, m.ExternalSessionKey, topology)
		if err != nil {
			return contracts.IngressReceipt{}, pgError(err)
		}
	}
	s, err := pgSession(ctx, tx, m.Owner, m.SessionID, " FOR UPDATE")
	if err != nil {
		return contracts.IngressReceipt{}, err
	}
	if s.AppID != m.AppID || s.AgentID != m.AgentID || s.ExternalSessionKey == "" {
		return contracts.IngressReceipt{}, contracts.ErrNotFound
	}
	if m.Topology != "" && m.Topology != s.Topology {
		return contracts.IngressReceipt{}, api.ErrConflict
	}
	var version int
	err = tx.QueryRowContext(ctx, `SELECT a.latest_version FROM user_agent_bindings b JOIN agent_definitions a ON a.id=b.agent_id
		JOIN dots d ON d.user_id=b.user_id JOIN sessions s ON s.dot_id=d.id AND s.agent_id=a.id AND s.id=$3
		JOIN users u ON u.id=b.user_id LEFT JOIN users creator ON creator.id=a.owner_user_id
		WHERE b.agent_id=$1 AND d.id=$2 AND b.enabled AND a.status='ACTIVE'
		AND ((a.visibility='SYSTEM' AND a.owner_user_id IS NULL) OR a.owner_user_id=u.id OR (a.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id)
			OR lamp_business_agent_authorized(s.app_id,a.id,a.owner_user_id))
		FOR SHARE OF b,a`, m.AgentID, s.DotID, s.ID).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.IngressReceipt{}, api.ErrUnauthorizedForAgent
	}
	if err != nil {
		return contracts.IngressReceipt{}, pgError(err)
	}
	hash := m.Digest()
	var got []byte
	rec := contracts.IngressReceipt{SessionID: s.ID}
	// A watcher can close enrollment without updating the definition itself.
	// Resolve the admission pin in a fresh snapshot after acquiring both locks.
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(pin.version,$3),q.request_hash,COALESCE(e.id::text,''),
		COALESCE(e.seq_no,0),COALESCE(q.run_id::text,''),COALESCE(q.delivery_mode,'')
		FROM sessions s`+admissionPinJoin+`
		LEFT JOIN external_message_receipts q ON q.session_id=s.id AND q.external_message_id=$2
		LEFT JOIN session_events e ON e.session_id=q.session_id AND e.external_message_id=q.external_message_id
		WHERE s.id=$1`, s.ID, m.ExternalMessageID, version).Scan(&version, &got, &rec.EventID, &rec.Seq, &rec.RunID, &rec.DeliveryMode)
	if err != nil {
		return contracts.IngressReceipt{}, pgError(err)
	}
	if got != nil {
		if !bytes.Equal(got, hash[:]) {
			return contracts.IngressReceipt{}, api.ErrConflict
		}
		rec.Duplicate = true
		return rec, pgError(tx.Commit())
	}
	if m.ExpectedVersion != 0 && m.ExpectedVersion != version || m.EffectiveVersion != 0 && m.EffectiveVersion != version {
		return contracts.IngressReceipt{}, api.ErrConflict
	}
	// The foreground run can still be a candidate while new turns use the baseline.
	s.AgentVersion = version
	parentHop := -1
	if m.Participant.ActorType == "AGENT" && m.Participant.ReplyToExternalMessageID != "" {
		reply := m.Participant.ReplyToExternalMessageID
		if id := contracts.PlatformParentID(reply); id != "" {
			// The platform event UUID is unique across agents. Only its hop
			// count can be inherited within this owner's logical business room.
			err = tx.QueryRowContext(ctx, `SELECT e.bot_hop_count FROM session_events e JOIN sessions room ON room.id=e.session_id
				WHERE e.id=$1 AND e.external_message_id=$2 AND e.role='assistant'
				AND room.dot_id=$3 AND room.app_id=$4 AND room.external_session_key=$5`, id, reply, s.DotID, s.AppID, s.ExternalSessionKey).Scan(&parentHop)
		} else {
			err = tx.QueryRowContext(ctx, "SELECT bot_hop_count FROM session_events WHERE session_id=$1 AND external_message_id=$2", s.ID, reply).Scan(&parentHop)
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return contracts.IngressReceipt{}, pgError(err)
		}
	}
	e, mode := m.MakeEvent(s, parentHop)
	e, err = pgAppendInTx(ctx, tx, s, e, s.LastSeq)
	if err != nil {
		return contracts.IngressReceipt{}, err
	}
	rec.EventID, rec.Seq, rec.DeliveryMode, rec.Event = e.ID, e.Seq, mode, e
	if mode == contracts.TriggerRun {
		if err := defcon.CheckWrite(); err != nil {
			return contracts.IngressReceipt{}, err
		}
		r, err := m.MakeRun(s, e)
		if err != nil {
			return contracts.IngressReceipt{}, err
		}
		parent, state := telemetry.Serialize(ctx)
		_, err = tx.ExecContext(ctx, `INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input,run_overrides,trigger_external_message_id,origin_event_seq,trace_parent,trace_state,bot_hop_count,agent_version)
			SELECT $1,user_id,$2,id,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13 FROM dots WHERE id=$3`, r.ID, []byte(r.Owner.TenantID), s.DotID, s.ID, r.Mode, string(r.Input), string(r.Overrides), e.ExternalMessageID, e.Seq, parent, state, e.BotHopCount, s.AgentVersion)
		if err != nil {
			return contracts.IngressReceipt{}, pgError(err)
		}
		if err = pgRunEvent(ctx, tx, r, contracts.RunStatusEvent(r)); err != nil {
			return contracts.IngressReceipt{}, err
		}
		if err = pgAdmitTurn(ctx, tx, r, contracts.ExplicitQueue(ctx), contracts.ContentOf(r)); err != nil {
			return contracts.IngressReceipt{}, err
		}
		rec.RunID = r.ID
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO external_message_receipts(session_id,external_message_id,request_hash,delivery_mode,run_id) VALUES($1,$2,$3,$4,$5)", s.ID, m.ExternalMessageID, hash[:], mode, nilID(rec.RunID))
	if err != nil {
		return contracts.IngressReceipt{}, pgError(err)
	}
	return rec, pgError(tx.Commit())
}

var _ contracts.ExternalIngress = (*Postgres)(nil)

func (p *Postgres) sessionParticipant(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
	return pgSessionParticipant(ctx, p.db, room, actor)
}

func pgSessionParticipant(ctx context.Context, db reader, room harness.Session, actor api.Participant) (bool, error) {
	var ok bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
 WHERE u.tenant_id=$1 AND u.subject=$2 AND s.id=$3 AND s.app_id=$4 AND s.status='ACTIVE' AND (
 (s.external_session_key IS NOT NULL AND EXISTS (SELECT 1 FROM session_events e WHERE e.session_id=s.id AND e.role='user' AND e.external_message_id IS NOT NULL AND e.participant->>'actor_id'=$5 AND e.participant->>'actor_type'=$6
 AND e.seq_no<=COALESCE(s.active_head_seq_no,s.last_seq_no) AND (e.seq_no>=s.tail_start_seq_no OR EXISTS (SELECT 1 FROM session_event_segments v WHERE v.view_session_id=s.id AND v.source_session_id=s.id AND e.seq_no BETWEEN v.first_seq AND v.last_seq))))
 OR (s.parent_session_id IS NOT NULL AND EXISTS (SELECT 1 FROM agent_runs r WHERE r.session_id=s.id AND r.parent_session_id=s.parent_session_id AND r.input#>>'{participant,actor_id}'=$5 AND r.input#>>'{participant,actor_type}'=$6))))`, contracts.TenantDigest(room.Owner.TenantID), room.Owner.UserID, room.ID, room.AppID, actor.ActorID, actor.ActorType).Scan(&ok)
	return ok, pgError(err)
}
