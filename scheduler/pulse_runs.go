package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/runqueue"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type scheduledInput struct {
	Text              string
	AnalysisOnly      bool             `json:"analysis_only,omitempty"`
	ContextMode       string           `json:"context_mode,omitempty"`
	Events            []bufferEvent    `json:"events,omitempty"`
	Participant       *api.Participant `json:"participant,omitempty"`
	WeaveStart        uint64           `json:"weave_start_seq,omitempty"`
	WeaveEnd          uint64           `json:"weave_end_seq,omitempty"`
	ConsolidateMemory bool             `json:"consolidate_memory,omitempty"`
	SnapshotRevision  int64            `json:"snapshot_revision,omitempty"`
}
type bufferEvent struct {
	traceParent, traceState string
	Sequence                int64           `json:"seq_no"`
	ExternalID              string          `json:"external_event_id"`
	ReceivedAt              time.Time       `json:"received_at"`
	Payload                 json.RawMessage `json:"payload"`
}

func queueStatus(ctx context.Context, tx *sql.Tx, sid, id string, step int, epoch int64, crashes int, phase string) error {
	payload, _ := json.Marshal(struct {
		Status  string `json:"status"`
		Step    int    `json:"checkpoint_step"`
		Epoch   int64  `json:"lease_epoch"`
		Crashes int    `json:"crash_takeover_count"`
		Phase   string `json:"phase,omitempty"`
	}{"QUEUED", step, epoch, crashes, phase})
	return runqueue.Append(ctx, tx, sid, id, "run.status", payload)
}

func enqueue(ctx context.Context, tx *sql.Tx, sid, tenant, origin string, input scheduledInput, overrides []byte) (string, error) {
	if err := defcon.CheckWrite(); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return "", err
	}
	kind := "TURN"
	if origin == "MEMORY_WEAVE" {
		kind = "MEMORY_WEAVE"
	}
	// An older Runtime ignores new input fields. Fence the very first claim
	// in the same INSERT so it cannot treat a briefing as a tool-enabled run.
	var checkpointVersion any
	phase := ""
	if input.AnalysisOnly {
		if origin != "PROACTIVE_EVENT_BATCH" || len(input.Events) == 0 || input.Participant == nil || input.Participant.ActorType != "HUMAN" {
			return "", api.ErrForbidden
		}
		checkpointVersion, phase = api.BriefingCheckpointVersion, "STEP_COMMITTED"
	}
	var id string
	parent, state := telemetry.Serialize(ctx)
	err = tx.QueryRowContext(ctx, `INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,parent_session_id,mode,input,run_overrides,origin,run_kind,trace_parent,trace_state,checkpoint,checkpoint_phase)
		SELECT gen_random_uuid(),d.user_id,$2,s.dot_id,s.id,s.parent_session_id,'immediate',$3,$4,$5,$6,$7,$8,
		       CASE WHEN $9::integer IS NOT NULL THEN jsonb_build_object('checkpoint_version',$9::integer,'phase',$10::text) END,$10
		FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=$1 AND s.status='ACTIVE' RETURNING id`,
		sid, []byte(tenant), string(encoded), string(overrides), origin, kind, parent, state, checkpointVersion, phase).Scan(&id)
	if err != nil {
		return "", err
	}
	if err = queueStatus(ctx, tx, sid, id, 0, 0, 0, phase); err != nil {
		return "", err
	}
	if kind == "TURN" {
		err = runqueue.Admit(ctx, tx, sid, id, input.Text, false)
	}
	return id, err
}

func (Pulse) thaw(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var id, sid, phase, parent, state string
	var step, crashes int
	var epoch int64
	err := tx.QueryRowContext(ctx, `WITH due AS (
		SELECT r.id FROM agent_runs r JOIN sessions s ON s.id=r.session_id
		WHERE r.traffic_class='LIVE' AND s.status='ACTIVE' AND r.status IN ('WAITING_TIMER','WAITING_REMOTE_JOB')
		AND r.wake_at IS NOT NULL AND r.wake_at<=statement_timestamp()
		AND ($1 OR r.run_kind<>'MEMORY_WEAVE' OR NOT (r.input @> '{"consolidate_memory":true}'))
		ORDER BY r.wake_at,r.id LIMIT 1 FOR NO KEY UPDATE OF r SKIP LOCKED)
		UPDATE agent_runs r SET status='QUEUED',wake_at=NULL,updated_at=clock_timestamp() FROM due WHERE r.id=due.id
		RETURNING r.id,r.session_id,r.checkpoint_step,r.lease_epoch,r.crash_takeover_count,r.checkpoint_phase,r.trace_parent,r.trace_state`,
		defcon.Current() < defcon.CoreSurvival).Scan(&id, &sid, &step, &epoch, &crashes, &phase, &parent, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return noWork, nil
	}
	if err != nil {
		return noWork, err
	}
	ctx, span := telemetry.Start(telemetry.Restore(ctx, parent, state), "scheduler.thaw", telemetry.Run(id), telemetry.Session(sid))
	err = queueStatus(ctx, tx, sid, id, step, epoch, crashes, phase)
	telemetry.End(span, err)
	return queued, err
}

const idleMemorySessions = `
		FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
		JOIN agent_definitions a ON a.id=s.agent_id JOIN agent_versions v ON v.agent_id=a.id AND v.version=a.latest_version
		LEFT JOIN agent_versions pin ON pin.agent_id=a.id AND pin.version=s.evolution_version AND NOT pin.rolled_back
		JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id LEFT JOIN users creator ON creator.id=a.owner_user_id
		WHERE s.traffic_class='LIVE' AND s.status='ACTIVE' AND s.topology='DIRECT' AND s.parent_session_id IS NULL
		AND u.tenant_subject IS NOT NULL AND NOT u.erasing
		AND NOT EXISTS (SELECT 1 FROM session_timeline_operations op WHERE op.session_id=s.id AND op.state='PENDING')
		AND s.last_activity_at<=now()-$1::bigint*interval '1 microsecond'
		AND a.status='ACTIVE' AND b.enabled AND v.memory_policy<>'NONE' AND coalesce(pin.memory_policy,v.memory_policy)<>'NONE'
		AND ((a.visibility='SYSTEM' AND a.owner_user_id IS NULL) OR a.owner_user_id=u.id OR (a.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id))
		AND (s.app_id IS NULL OR EXISTS(SELECT 1 FROM tenant_apps app WHERE app.id=s.app_id AND app.status='ACTIVE' AND app.allowed_agent_ids ? s.agent_id))
		AND NOT EXISTS(SELECT 1 FROM agent_runs r WHERE r.session_id=s.id AND ` + runqueue.Nonterminal + `)`

// Migration 0010 bounds the active head by the physical tail. A visible
// tail therefore implies the literal predicate of sessions_idle_weave
// (0007). Keep both checks so a rewind cannot expose a hidden suffix.
const weaveCandidate = `SELECT s.id,u.tenant_subject,s.last_weaved_seq_no+1,least(coalesce(s.active_head_seq_no,s.last_seq_no),s.last_weaved_seq_no+64)` + idleMemorySessions + `
		AND s.last_seq_no>s.last_weaved_seq_no
		AND coalesce(s.active_head_seq_no,s.last_seq_no)>s.last_weaved_seq_no
		AND (s.weave_retry_at IS NULL OR s.weave_retry_at<=now())
		ORDER BY s.last_activity_at,s.id LIMIT 1 FOR NO KEY UPDATE OF s SKIP LOCKED`

func (p Pulse) weave(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var sid, tenant string
	var input scheduledInput
	err := tx.QueryRowContext(ctx, weaveCandidate, p.WeaveIdleAfter.Microseconds()).Scan(&sid, &tenant, &input.WeaveStart, &input.WeaveEnd)
	if errors.Is(err, sql.ErrNoRows) {
		return noWork, nil
	}
	if err != nil {
		return noWork, err
	}
	// Cool down failed/abandoned jobs. A successful cursor commit clears it
	// so a large idle history can continue immediately from the next page.
	if _, err = tx.ExecContext(ctx, "UPDATE sessions SET weave_retry_at=now()+interval '10 minutes' WHERE id=$1", sid); err != nil {
		return noWork, err
	}
	ctx, span := telemetry.Start(ctx, "scheduler.weave", telemetry.Session(sid))
	id, err := enqueue(ctx, tx, sid, tenant, "MEMORY_WEAVE", input, []byte("{}"))
	if err == nil && span.IsRecording() {
		span.SetAttributes(telemetry.Run(id))
	}
	telemetry.End(span, err)
	return queued, err
}
