package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// collectEvolution processes one committed receipt. Only the source transaction
// enqueues a small reference; all journal reads and statistics run here.
func (p Pulse) collectEvolution(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var item int64
	var kind, runID, sid, uid, aid, status string
	var version, steps int
	var originSeq int64
	var capturedAt time.Time
	var enabled, allowMining, allowBrowser, business bool
	// A personal vote can precede dispatch or follow a later publication.
	// The run projects the executed revision at each commit and retains its
	// admission revision on failure before the first checkpoint. Business
	// enrollment remains pinned to the separately verified inbox revision.
	err := tx.QueryRowContext(ctx, `SELECT q.id,q.kind,q.run_id,q.session_id,q.user_id,q.agent_id,
		CASE WHEN room.app_id IS NOT NULL THEN q.agent_version
		     WHEN r.agent_version>0 THEN r.agent_version
		     WHEN r.checkpoint->>'agent_version' ~ '^[1-9][0-9]{0,8}$' THEN (r.checkpoint->>'agent_version')::int
		     ELSE 0 END, q.observed_at,
		r.status,CASE WHEN r.checkpoint->>'ModelStep' ~ '^[0-9]{1,8}$' THEN (r.checkpoint->>'ModelStep')::int ELSE 0 END,
		CASE WHEN r.checkpoint->>'OriginSeq' ~ '^[0-9]{1,18}$' THEN (r.checkpoint->>'OriginSeq')::bigint ELSE 0 END,
		CASE WHEN room.app_id IS NOT NULL THEN business.business_app_id IS NOT NULL
		 AND business.agent_version=q.agent_version AND r.agent_version=q.agent_version
		 AND lamp_business_session_authorized(room.id)
		ELSE coalesce(participant.tenant_id=creator.tenant_id AND (a.visibility='PUBLIC' OR (a.visibility='PRIVATE' AND a.owner_user_id=q.user_id)) AND a.status='ACTIVE'
		 AND a.evolution_policy->>'enabled'='true' AND a.evolution_policy->>'mode' IN ('AUTO_CANARY','SUGGEST_ONLY')
		 AND EXISTS(SELECT FROM user_agent_bindings b WHERE b.user_id=q.user_id AND b.agent_id=q.agent_id AND b.enabled),false) END,
		room.app_id IS NOT NULL, room.app_id IS NULL AND a.owner_user_id=q.user_id,
		NOT r.browser_trace_incomplete AND coalesce(a.evolution_policy->'allowed_targets' ? 'SKILL_CRYSTALLIZATION',false)
		AND EXISTS (SELECT FROM sessions s JOIN session_events e ON e.session_id=s.id
			WHERE s.id=q.session_id AND s.agent_id=q.agent_id AND s.dot_id=r.dot_id AND s.status='ACTIVE'
			AND e.seq_no=CASE WHEN r.checkpoint->>'OriginSeq' ~ '^[0-9]{1,18}$' THEN (r.checkpoint->>'OriginSeq')::bigint END
			AND e.role='user' AND e.participant IS NULL AND e.bot_hop_count=0 AND e.subtype=''
			AND e.seq_no<=coalesce(s.active_head_seq_no,s.last_seq_no)
			AND (e.seq_no>=s.tail_start_seq_no OR EXISTS(SELECT FROM session_event_segments v WHERE v.view_session_id=s.id
				AND v.source_session_id=s.id AND e.seq_no BETWEEN v.first_seq AND v.last_seq)))
		FROM evolution_observation_inbox q JOIN agent_runs r ON r.id=q.run_id
		JOIN sessions room ON room.id=r.session_id
		LEFT JOIN evolution_business_runs business ON business.run_id=r.id AND business.business_app_id=room.app_id
		JOIN agent_definitions a ON a.id=q.agent_id
		JOIN users creator ON creator.id=a.owner_user_id JOIN users participant ON participant.id=q.user_id
		WHERE NOT EXISTS (SELECT FROM evolution_observation_inbox prior WHERE prior.user_id=q.user_id AND prior.agent_id=q.agent_id AND prior.id<q.id)
		ORDER BY q.id LIMIT 1 FOR UPDATE OF q SKIP LOCKED`).Scan(&item, &kind, &runID, &sid, &uid, &aid, &version, &capturedAt, &status, &steps, &originSeq, &enabled, &business, &allowMining, &allowBrowser)
	if errors.Is(err, sql.ErrNoRows) {
		return noWork, nil
	}
	if err != nil {
		return noWork, fmt.Errorf("claim evolution observation: %w", err)
	}
	// Pre-0021 rows without a recorded revision cannot be attributed safely.
	enabled = enabled && version > 0

	record := func(signal string) error {
		if !allowMining {
			return nil
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO friction_signals(id,user_id,agent_id,agent_version,session_id,run_id,kind,event_seq,created_at)
		   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(id) DO NOTHING`,
			runID+"/"+signal, uid, aid, version, sid, runID, signal, originSeq, capturedAt)
		return err
	}
	done := status == "COMPLETED" || status == "FAILED" || status == "QUARANTINED_POISON_PILL" || status == "CANCELED"
	if enabled && kind == "USER_REWIND" {
		err = record("USER_REWIND")
	}
	if enabled && kind == "FEEDBACK" && done {
		err = record("EXPLICIT_NEGATIVE_FEEDBACK")
	}
	if err == nil && enabled && (kind == "USER_REWIND" || kind == "FEEDBACK" && done) {
		_, err = tx.ExecContext(ctx, `UPDATE evolution_run_outcomes SET had_friction=true WHERE run_id=$1 AND NOT had_friction`, runID)
	}
	if enabled && kind == "RUN_FINISHED" && done {
		var signals []string
		rows, e := tx.QueryContext(ctx, `SELECT DISTINCT CASE
			  WHEN event_type='agent.steer.applied' THEN 'USER_STEER_CORRECTION'
			  WHEN event_type='agent.feedback.negative' THEN 'EXPLICIT_NEGATIVE_FEEDBACK'
			  WHEN data->>'decision'='REJECT' THEN 'HITL_REJECTED'
			  WHEN data->>'decision'='MODIFY_AND_APPROVE' THEN 'HITL_ARGS_MODIFIED'
			END FROM run_stream_events WHERE run_id=$1 AND
			 (event_type IN ('agent.steer.applied','agent.feedback.negative') OR
			 (event_type='agent.interaction.resolved' AND data->>'decision' IN ('REJECT','MODIFY_AND_APPROVE')))
			UNION SELECT 'REPEATED_TOOL_ERROR' WHERE EXISTS (
			 SELECT FROM run_stream_events WHERE run_id=$1 AND event_type='tool.result' AND data#>>'{result,status}'='ERROR'
			 AND data->>'tool_name'<>'' AND data->>'call_id'<>''
			 GROUP BY data->>'tool_name' HAVING count(DISTINCT data->>'call_id')>=2)`, runID)
		if e != nil {
			return noWork, e
		}
		for rows.Next() {
			var s string
			if e = rows.Scan(&s); e != nil {
				rows.Close()
				return noWork, e
			}
			signals = append(signals, s)
		}
		if e = rows.Err(); e != nil {
			rows.Close()
			return noWork, e
		}
		if e = rows.Close(); e != nil {
			return noWork, e
		}

		if status == "COMPLETED" && steps > 0 {
			var high bool
			// Compare like-for-like completed runs. Three earlier measurements
			// establish a median; the window is bounded and indexed by owner.
			e = tx.QueryRowContext(ctx, `SELECT coalesce(count(*)>=3 AND $1 > 2.5 * percentile_cont(0.5) WITHIN GROUP (ORDER BY steps),false)
				FROM (SELECT steps FROM evolution_run_outcomes WHERE user_id=$2 AND agent_id=$3 AND agent_version=$4
				AND NOT failed AND steps>0 AND finished_at<=$5 AND run_id<>$6 ORDER BY finished_at DESC,run_id LIMIT 128) recent`,
				steps, uid, aid, version, capturedAt, runID).Scan(&high)
			if e != nil {
				return noWork, e
			}
			if high {
				signals = append(signals, "HIGH_STEP_FRICTION_SUCCESS")
			}
		}
		for _, signal := range signals {
			if e = record(signal); e != nil {
				return noWork, e
			}
		}
		var drift bool
		if allowMining && allowBrowser && status == "COMPLETED" {
			// Wait for the whole recovery turn. A drift checkpoint alone has
			// no evidence of the interactive steps that repaired the workflow.
			e = tx.QueryRowContext(ctx, `WITH drifts AS (
				SELECT DISTINCT skill_digest,failed_step FROM browser_workflow_receipts
				WHERE run_id=$1 AND session_id=$2 AND user_id=$3 AND agent_id=$4 AND agent_version=$5 AND outcome='dom_drift_fallback'
			), saved AS (
				INSERT INTO friction_signals(id,user_id,agent_id,agent_version,session_id,run_id,kind,event_seq,created_at,broken_skill_digest,failed_step,recovery_run_id)
				SELECT $1::uuid::text||'/CRYSTALLIZED_SKILL_DRIFT/'||skill_digest||'/'||failed_step,$3,$4,$5,$2,$1,
					'CRYSTALLIZED_SKILL_DRIFT',$6,$7,skill_digest,failed_step,$1 FROM drifts ON CONFLICT DO NOTHING
			)
			SELECT EXISTS(SELECT FROM drifts)`, runID, sid, uid, aid, version, originSeq, capturedAt).Scan(&drift)
			if e != nil {
				return noWork, fmt.Errorf("project browser drift: %w", e)
			}
			if !drift {
				var ready bool
				e = tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM browser_workflow_receipts WHERE run_id=$1)
					AND EXISTS(SELECT FROM browser_action_traces
					WHERE run_id=$1 AND session_id=$2 AND user_id=$3 AND agent_id=$4 AND agent_version=$5
					AND workflow_operation_id IS NULL AND action->>'success'='true'
					GROUP BY target_domain HAVING count(*)>=4)`, runID, sid, uid, aid, version).Scan(&ready)
				if e != nil {
					return noWork, e
				}
				if ready {
					if e = record("BROWSER_WORKFLOW_READY"); e != nil {
						return noWork, e
					}
				}
			}
		}

		// A user-canceled turn can carry feedback but is neither a clean
		// completion nor a system failure in a canary's terminal cohort.
		if status != "CANCELED" {
			_, err = tx.ExecContext(ctx, `INSERT INTO evolution_run_outcomes(run_id,user_id,agent_id,agent_version,session_id,failed,steps,finished_at,had_friction)
				VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(run_id) DO NOTHING`, runID, uid, aid, version, sid, status != "COMPLETED", steps, capturedAt, len(signals) > 0 || drift)
		}
	}
	if err != nil {
		return noWork, err
	}
	// One terminal vote per enrolled human run, regardless of whether the
	// user voted before or after completion. Cancellations have no outcome.
	if business && enabled && done && status != "CANCELED" {
		_, err = tx.ExecContext(ctx, `UPDATE evolution_business_runs b SET negative_at=$2
		 WHERE b.run_id=$1 AND b.negative_at IS NULL
		 AND EXISTS(SELECT FROM evolution_run_outcomes o WHERE o.run_id=b.run_id)
		 AND EXISTS(SELECT FROM run_stream_events e WHERE e.run_id=b.run_id AND e.event_type='agent.feedback.negative')`, runID, capturedAt)
		if err != nil {
			return noWork, err
		}
	}
	_, err = tx.ExecContext(ctx, `WITH consumed AS (DELETE FROM evolution_observation_inbox WHERE id=$1 RETURNING id)
        SELECT pg_notify('lamp_evolution_watch','') FROM consumed WHERE $2::boolean`, item, enabled)
	return observed, err
}

// A periodic pulse admits EVOLUTION_CYCLE work once enough unconsumed signals
// exist. The same database function fences manual triggers and scheduler replicas.
func (p Pulse) scheduleEvolution(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var agent, owner, tenant, source string
	var browser bool
	err := tx.QueryRowContext(ctx, `SELECT a.id,u.id,convert_from(u.tenant_subject,'UTF8'), pending.first_id,pending.browser
		FROM agent_definitions a JOIN users u ON u.id=a.owner_user_id
		JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=a.id AND b.enabled
		CROSS JOIN LATERAL (SELECT count(*) AS n,min(id) AS first_id,
			coalesce(bool_or(kind IN ('BROWSER_WORKFLOW_READY','CRYSTALLIZED_SKILL_DRIFT')),false) AS browser FROM (
			SELECT f.id,f.kind FROM friction_signals f JOIN sessions s ON s.id=f.session_id JOIN dots d ON d.id=s.dot_id
			WHERE s.traffic_class='LIVE' AND f.user_id=u.id AND f.agent_id=a.id AND d.user_id=u.id AND s.agent_id=a.id
			AND (f.kind NOT IN ('BROWSER_WORKFLOW_READY','CRYSTALLIZED_SKILL_DRIFT')
				OR a.evolution_policy->'allowed_targets' ? 'SKILL_CRYSTALLIZATION')
			AND f.agent_version=a.latest_version AND f.campaign_id IS NULL ORDER BY f.created_at,f.id LIMIT 64) signals) pending
		WHERE u.traffic_class='LIVE' AND a.visibility IN ('PRIVATE','PUBLIC') AND a.status='ACTIVE' AND u.tenant_subject IS NOT NULL
		AND a.evolution_policy->>'enabled'='true' AND a.evolution_policy->>'mode' IN ('AUTO_CANARY','SUGGEST_ONLY')
		AND coalesce((SELECT s.canary_eligible
		 FROM evolution_agent_suites s WHERE s.user_id=u.id AND s.agent_id=a.id ORDER BY s.version DESC LIMIT 1),true)
		AND (pending.browser OR pending.n>=coalesce(nullif(a.evolution_policy->>'signal_threshold','')::int,3))
		AND NOT EXISTS (SELECT FROM evolution_campaigns c WHERE c.agent_id=a.id AND c.user_id=u.id
		   AND c.status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE'))
		ORDER BY pending.first_id,a.id LIMIT 1 FOR UPDATE OF a SKIP LOCKED`).Scan(&agent, &owner, &tenant, &source, &browser)
	if errors.Is(err, sql.ErrNoRows) {
		return noWork, nil
	}
	if err != nil {
		return noWork, fmt.Errorf("find evolution cycle: %w", err)
	}
	var campaign sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT lamp_enqueue_evolution_cycle($1,$2,$3,'EVOLUTION_CYCLE.'||md5($4),$5)`, agent, owner, tenant, source, !browser).Scan(&campaign)
	if err != nil {
		return noWork, fmt.Errorf("schedule evolution cycle: %w", err)
	}
	if !campaign.Valid {
		return noWork, nil
	}
	return queued, nil
}
