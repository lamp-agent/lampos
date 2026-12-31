package pgstore

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lib/pq"
)

// Bound the lookup before touching canonical events. This ordering matches
// mission_owner_runs. The second query uses the event primary key, independent
// of journal retention, transcript contents and future checkpoint formats.
const recentAnswers = `SELECT id,checkpoint_step FROM agent_runs
 WHERE dot_id=$1 AND origin='USER_TURN' AND lamp_mission_bucket(status)=2
 AND status='COMPLETED' AND run_kind='TURN' AND traffic_class='LIVE' AND parent_session_id IS NULL
 ORDER BY (CASE WHEN lamp_mission_bucket(status)=2 THEN updated_at ELSE created_at END) DESC,id DESC LIMIT $2`

const authorizedUses = `WITH candidates AS (
 SELECT * FROM unnest($1::uuid[],$2::uuid[]) WITH ORDINALITY AS x(run_id,event_id,ord))
 SELECT r.id,s.id,s.agent_id,e.seq_no,e.created_at,
  jsonb_build_object('lamp_feedback_run_id',e.tool_payload->'lamp_feedback_run_id',
    'lamp_eval_origin_seq',e.tool_payload->'lamp_eval_origin_seq','lamp_memory_uses',e.tool_payload->'lamp_memory_uses')
 FROM candidates x JOIN agent_runs r ON r.id=x.run_id AND r.dot_id=$3
 JOIN sessions s ON s.id=r.session_id AND s.dot_id=r.dot_id
 JOIN session_events e ON e.id=x.event_id AND e.session_id=s.id
 JOIN users u ON u.id=r.user_id AND NOT u.erasing
 JOIN user_agent_bindings b ON b.user_id=r.user_id AND b.agent_id=s.agent_id AND b.enabled
 JOIN agent_definitions d ON d.id=s.agent_id AND d.status='ACTIVE' ` + pgSessionVersionJoin + `
 WHERE s.status='ACTIVE' AND s.app_id IS NULL AND s.topology='DIRECT' AND s.traffic_class='LIVE'
 AND s.parent_session_id IS NULL AND s.agent_id NOT LIKE 'sys.%'
 AND (d.visibility='SYSTEM' OR d.owner_user_id=u.id OR (d.visibility='PUBLIC' AND EXISTS(
      SELECT FROM users creator WHERE creator.id=d.owner_user_id AND creator.tenant_id=u.tenant_id)))
 AND (s.evolution_version IS NULL OR pin.version IS NOT NULL)
 AND v.memory_policy<>'NONE' AND coalesce(pin.memory_policy,v.memory_policy)<>'NONE'
 AND (($4='USER_GLOBAL' AND v.memory_policy='GLOBAL_AND_AGENT' AND coalesce(pin.memory_policy,v.memory_policy)='GLOBAL_AND_AGENT')
   OR ($4='AGENT_SCOPED' AND s.agent_id=$5))
 AND ((v.tool_policy->'always_loaded_tools') ?| ARRAY['search_memory','memory_search']
   OR (v.tool_policy->'allowed_tools') ?| ARRAY['search_memory','memory_search'])
 AND (pin.version IS NULL OR (pin.tool_policy->'always_loaded_tools') ?| ARRAY['search_memory','memory_search']
   OR (pin.tool_policy->'allowed_tools') ?| ARRAY['search_memory','memory_search'])
 AND e.role='assistant' AND e.modality='TEXT' AND e.call_id IS NULL
 AND e.seq_no<=coalesce(s.active_head_seq_no,s.last_seq_no)
 AND (e.seq_no>=s.tail_start_seq_no OR EXISTS(SELECT FROM session_event_segments seg
   WHERE seg.view_session_id=s.id AND seg.source_session_id=s.id AND e.seq_no BETWEEN seg.first_seq AND seg.last_seq))
 AND e.tool_payload ? 'lamp_memory_uses'
 ORDER BY x.ord`

func (p *Postgres) ListMemoryUses(ctx context.Context, owner api.Scope, id string, history bool) (api.MemoryUses, error) {
	out := api.MemoryUses{Items: []api.MemoryUse{}, RecentRunLimit: memory.RecentRunLimit}
	if err := owner.Validate(); err != nil {
		return out, err
	}
	if !contracts.ValidID(id) {
		return out, contracts.ErrNotFound
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var dot, scope, agent, fact string
	if err = tx.QueryRowContext(ctx, `SELECT dot_id,scope,coalesce(agent_id,''),content FROM memories
 WHERE dot_id=(`+pgOwnedDot+`) AND id=$3 AND forgotten_at IS NULL AND ($4 OR superseded_at IS NULL)`,
		contracts.TenantDigest(owner.TenantID), owner.UserID, id, history).Scan(&dot, &scope, &agent, &fact); err != nil {
		return out, pgError(err)
	}
	revision := memory.FactRevision(id, fact)
	rows, err := tx.QueryContext(ctx, recentAnswers, dot, memory.RecentRunLimit)
	if err != nil {
		return out, err
	}
	var runs, events []string
	for rows.Next() {
		var run string
		var step int
		if err = rows.Scan(&run, &step); err != nil {
			rows.Close()
			return out, err
		}
		runs = append(runs, run)
		events = append(events, harness.RunEventID(run, step, 0))
	}
	if err = rows.Err(); err != nil || len(events) == 0 {
		return out, err
	}
	rows, err = tx.QueryContext(ctx, authorizedUses, pq.Array(runs), pq.Array(events), dot, scope, agent)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var use api.MemoryUse
		var raw []byte
		if err = rows.Scan(&use.RunID, &use.SessionID, &use.AgentID, &use.AnswerSeq, &use.AnsweredAt, &raw); err != nil {
			return out, err
		}
		if use.Via = memory.AnswerSource(raw, use.RunID, use.AnswerSeq, id, revision); use.Via != "" {
			out.Items = append(out.Items, use)
			if len(out.Items) == memory.MaxRecentUses {
				break
			}
		}
	}
	return out, rows.Err()
}
