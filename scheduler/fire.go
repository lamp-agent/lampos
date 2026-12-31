package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/runqueue"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (p Pulse) fire(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var id string
	var now time.Time
	// Claim the session as well so a busy conversation cannot hold up other
	// rooms or invert the lock order with an interactive input transaction.
	err := tx.QueryRowContext(ctx, `SELECT t.id,clock_timestamp() FROM triggers t JOIN sessions s ON s.id=t.session_id WHERE s.traffic_class='LIVE' AND t.status='ACTIVE' AND t.next_fire_at<=clock_timestamp() AND ($2 OR t.kind='EVENT_STREAM')
 AND (SELECT count(*) FROM session_turn_queue q WHERE q.session_id=t.session_id AND q.status='PENDING')<$1
 ORDER BY t.next_fire_at,t.id LIMIT 1 FOR UPDATE OF t SKIP LOCKED FOR NO KEY UPDATE OF s SKIP LOCKED`, runqueue.MaxPending, defcon.Current() < defcon.CoreSurvival).Scan(&id, &now)
	if errors.Is(err, sql.ErrNoRows) {
		return noWork, nil
	}
	if err != nil {
		return noWork, err
	}
	t, err := scan(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM triggers WHERE id=$1", id))
	if err != nil {
		return noWork, err
	}
	var c pulse.Caller
	var ov []byte
	var parent, state string
	err = tx.QueryRowContext(ctx, "SELECT tenant_id,user_id,actor_id,actor_type,run_overrides,trace_parent,trace_state FROM triggers WHERE id=$1", id).Scan(&c.Owner.TenantID, &c.Owner.UserID, &c.ActorID, &c.ActorType, &ov, &parent, &state)
	if err != nil {
		return noWork, err
	}
	// No Gateway participates in a firing. Recompute the grant under lock
	// using the current application, Agent and visible room history.
	grant, err := sessionGrant(ctx, tx, c, t.SessionID, t.AgentID)
	if errors.Is(err, pulse.ErrNotFound) || err == nil && grant.validate(t.Spec) != nil {
		return advanced, cancelTrigger(ctx, tx, id)
	}
	if err != nil {
		return noWork, err
	}
	input := scheduledInput{Text: t.Instruction, AnalysisOnly: grant.managed, ContextMode: t.ContextMode,
		Participant: &api.Participant{ActorID: c.ActorID, ActorType: c.ActorType, DisplayName: c.ActorID}}
	if t.Kind == pulse.EventStream && len(ov) > 0 && string(ov) != "{}" {
		var m map[string]any
		if json.Unmarshal(ov, &m) == nil {
			delete(m, "context_mode")
			if cleaned, e := json.Marshal(m); e == nil {
				ov = cleaned
			}
		}
	}
	origin := "PROACTIVE_CRON"
	slot := t.NextFireAt.UTC().Format(time.RFC3339Nano)
	switch t.Kind {
	case pulse.Cron:
		if t.Snapshot != nil {
			// Keep both pinned account generations locked through admission.
			// Missing, revoked or replaced grants suspend this subscription,
			// not the whole scheduler. Transient SQL errors still roll back.
			if _, _, err := bindSnapshot(ctx, tx, c, t.Spec); errors.Is(err, api.ErrForbidden) {
				_, err = tx.ExecContext(ctx, `UPDATE triggers SET next_fire_at=NULL,
					revision=revision+1,updated_at=clock_timestamp() WHERE id=$1`, id)
				return advanced, err
			} else if err != nil {
				return noWork, err
			}
			input.SnapshotRevision = t.Revision
		}
		rule, e := schedule(t.Spec)
		if e != nil {
			return noWork, e
		}
		next := rule.Next(now)
		if next.IsZero() {
			return noWork, api.ErrInvalid
		}
		_, err = tx.ExecContext(ctx, "UPDATE triggers SET next_fire_at=$2 WHERE id=$1", id, next)
		if err != nil {
			return noWork, err
		}
		// A prolonged outage can leave an obsolete head slot followed by
		// eligible slots in the catch-up window. Seek directly to that window.
		window := time.Duration(t.MaxCatchupSeconds) * time.Second
		if t.MisfirePolicy == pulse.SkipMissed && window >= time.Minute {
			window = time.Minute - time.Nanosecond
		}
		earliest := now.Add(-window)
		if t.NextFireAt.Before(earliest) {
			due := rule.Next(earliest.Add(-time.Nanosecond))
			if due.IsZero() || due.After(now) {
				return advanced, nil
			}
			slot = due.UTC().Format(time.RFC3339Nano)
		}
	case pulse.OneShot:
		_, err = tx.ExecContext(ctx, "UPDATE triggers SET next_fire_at=NULL,status='COMPLETED',revision=revision+1,updated_at=now() WHERE id=$1", id)
		if err != nil {
			return noWork, err
		}
	case pulse.EventStream:
		rows, e := tx.QueryContext(ctx, "SELECT seq_no,external_event_id,received_at,payload,trace_parent,trace_state FROM trigger_event_buffer WHERE trigger_id=$1 AND consumed_at IS NULL ORDER BY seq_no LIMIT $2 FOR UPDATE", id, t.MaxBatchSize)
		if e != nil {
			return noWork, e
		}
		for rows.Next() {
			var ev bufferEvent
			if e = rows.Scan(&ev.Sequence, &ev.ExternalID, &ev.ReceivedAt, &ev.Payload, &ev.traceParent, &ev.traceState); e != nil {
				rows.Close()
				return noWork, e
			}
			input.Events = append(input.Events, ev)
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return noWork, e
		}
		if len(input.Events) == 0 {
			return advanced, refreshBatch(ctx, tx, t)
		}
		if len(input.Events) == 1 && pulse.IsGitHubNotificationID(input.Events[0].ExternalID) {
			// The revision pins a fixed snapshot of this delivery. Older
			// workers reject snapshots on event batches instead of treating
			// this notification as an ordinary instruction to a model.
			input.SnapshotRevision = t.Revision
		}
		end := input.Events[len(input.Events)-1].Sequence
		slot = fmt.Sprintf("batch:%d:%d", input.Events[0].Sequence, end)
		origin = "PROACTIVE_EVENT_BATCH"
	default:
		return noWork, api.ErrInvalid
	}
	// The first traced event owns a coalesced batch. Link the remaining
	// producers without putting tracing metadata into the model input.
	for _, ev := range input.Events {
		if ev.traceParent != "" {
			parent, state = ev.traceParent, ev.traceState
			break
		}
	}
	ctx, span := telemetry.Start(telemetry.Restore(ctx, parent, state), "scheduler.fire",
		telemetry.Agent(t.AgentID), telemetry.Session(t.SessionID))
	defer func() { telemetry.End(span, err) }()
	for _, ev := range input.Events {
		if ev.traceParent != "" && ev.traceParent != parent {
			telemetry.Link(span, ev.traceParent, ev.traceState)
		}
	}
	rid, err := enqueue(ctx, tx, t.SessionID, c.Owner.TenantID, origin, input, ov)
	if err != nil {
		return noWork, err
	}
	if n := len(input.Events); n > 0 {
		// An immutable event receipt must still identify a silent batch.
		// Commit all members and the run together or leave them all pending.
		result, err := tx.ExecContext(ctx, `UPDATE trigger_event_buffer SET
		    consumed_at=clock_timestamp(),payload=NULL,run_id=$3,batch_size=$4
		    WHERE trigger_id=$1 AND consumed_at IS NULL AND seq_no<=$2`,
			id, input.Events[n-1].Sequence, rid, n)
		if err != nil {
			return noWork, err
		}
		if affected, e := result.RowsAffected(); e != nil || affected != int64(n) {
			return noWork, fmt.Errorf("event batch changed during firing: %w", api.ErrConflict)
		}
		if err = refreshBatch(ctx, tx, t); err != nil {
			return noWork, err
		}
	}
	if span.IsRecording() {
		span.SetAttributes(telemetry.Run(rid))
	}
	parent, state = telemetry.Serialize(ctx)
	_, err = tx.ExecContext(ctx, "INSERT INTO trigger_firings(trigger_id,slot_key,run_id,trace_parent,trace_state) VALUES($1,$2,$3,$4,$5)", id, slot, rid, parent, state)
	if err == nil && input.AnalysisOnly {
		err = enrollBriefingReview(ctx, tx, t.SessionID, rid)
	}
	return queued, err
}
