package pgstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// The firing, lease and session are already locked by CommitRunStep. Publish
// the new baseline and all owner proposals in that same transaction. A partial
// provider page or a stale revision must never erase a previous baseline.
func pgCalendarObservation(ctx context.Context, tx *sql.Tx, r contracts.Run, s harness.Session, step contracts.RunStep) error {
	scan := step.CalendarObservation
	_, version := contracts.RunCheckpointMetadata(step.Checkpoint)
	if s.AppID != "" || s.ParentSessionID != "" || version < 1 || scan.Revision < 1 || len(scan.Calendar) != 64 || scan.Starts == nil || len(scan.Starts) > 500 {
		return api.ErrInvalid
	}
	var previous []byte
	var id, label string
	var now time.Time
	err := tx.QueryRowContext(ctx, `SELECT t.id,t.calendar_observation,w.account_label,clock_timestamp()
     FROM triggers t JOIN trigger_firings f ON f.trigger_id=t.id
     JOIN agent_runs r ON r.id=f.run_id AND r.session_id=t.session_id
     JOIN user_oauth_connections o ON o.user_id=r.user_id AND o.id=(t.snapshot->>'connection_id')::uuid
     JOIN user_oauth_connections w ON w.user_id=r.user_id AND w.id=(t.snapshot->>'prep_connection_id')::uuid
     WHERE r.id=$1 AND f.fired_at=$2 AND t.tenant_id=$3 AND t.user_id=$4 AND t.agent_id=$5
       AND t.actor_id=t.user_id AND t.actor_type='HUMAN' AND t.kind='CRON' AND t.status='ACTIVE' AND t.next_fire_at IS NOT NULL
       AND t.revision=$6 AND r.input->>'snapshot_revision'=t.revision::text
       AND t.snapshot->>'kind'='google_calendar_prep' AND r.traffic_class='LIVE'
       AND w.status='ACTIVE' AND o.status='ACTIVE' AND w.provider='google' AND o.provider='google'
     FOR UPDATE OF t FOR SHARE OF w,o`, r.ID, scan.FiredAt, r.Owner.TenantID, r.Owner.UserID, s.AgentID, scan.Revision).Scan(&id, &previous, &label, &now)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err != nil {
		return pgError(err)
	}
	var old api.CalendarObservation
	if len(previous) > 0 {
		if err := json.Unmarshal(previous, &old); err != nil {
			return api.ErrInvalid
		}
		if old.Revision == scan.Revision && !old.FiredAt.Before(scan.FiredAt) {
			return nil
		}
	}
	data, err := json.Marshal(scan)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE triggers SET calendar_observation=$2 WHERE id=$1`, id, string(data)); err != nil {
		return pgError(err)
	}
	available := maps.Clone(scan.Starts)
	for k := range scan.Blocked {
		delete(available, k)
	}
	free, err := json.Marshal(available)
	if err != nil {
		return err
	}
	// Expire a pending approval when the event disappears, moves again, the
	// source changes or the trigger gets rebound. The worker checks it again.
	_, err = tx.ExecContext(ctx, `UPDATE proactive_inbox_items SET status='EXPIRED',decided_at=clock_timestamp()
     WHERE tenant_id=$1 AND user_id=$2 AND session_id=$3 AND action_kind='calendar_prep' AND status='PENDING_APPROVAL'
       AND draft_payload#>>'{calendar,trigger_id}'=$4
       AND (draft_payload#>>'{calendar,revision}'<>$5::text OR draft_payload#>>'{calendar,calendar}'<>$6
       OR ($7::jsonb->>(draft_payload#>>'{calendar,instance}')) IS DISTINCT FROM draft_payload#>>'{preview,start}')`,
		r.Owner.TenantID, r.Owner.UserID, s.ID, id, fmt.Sprint(scan.Revision), scan.Calendar, string(free))
	if err != nil {
		return pgError(err)
	}
	if old.Revision != scan.Revision || old.Calendar != scan.Calendar {
		return nil
	}

	var dismissed map[string]bool
	for _, key := range slices.Sorted(maps.Keys(available)) {
		start, was := scan.Starts[key], old.Starts[key]
		shift := start.Sub(was)
		prep := start.Add(-api.PrepDuration)
		if was.IsZero() || shift.Abs() < api.PrepDuration || !prep.After(now) {
			continue
		}
		// Dismissing one occurrence suppresses later nudges even if its
		// organizer keeps moving it. Other instances of the series remain eligible.
		if dismissed == nil {
			dismissed, err = dismissedInstances(ctx, tx, r.Owner, scan.Calendar, string(free))
			if err != nil {
				return err
			}
		}
		if dismissed[key] {
			continue
		}
		draft := api.CalendarPrepDraft{PreviousStart: was, Start: start, PrepStart: prep, PrepEnd: start, ShiftMinutes: int(shift / time.Minute)}
		raw, err := json.Marshal(draft)
		if err != nil {
			return err
		}
		// Same occurrence and target time converge even for overlapping
		// subscriptions. Separate trigger firings can never create two blocks.
		block := sha256.Sum256([]byte(key + "|" + start.UTC().Format(time.RFC3339Nano)))
		eventID := hex.EncodeToString(block[:])
		binding := api.CalendarPrepBinding{TriggerID: id, Revision: scan.Revision, Calendar: scan.Calendar, Instance: key, BlockID: eventID}
		item := api.ProactiveInboxItem{ItemID: "prep-" + eventID, SessionID: s.ID, SourceRunID: r.ID, AgentID: s.AgentID, AgentVersion: version,
			Title: "A meeting moved", Summary: fmt.Sprintf("The meeting moved from %s to %s. Reserve 15 minutes of private preparation before the new start?", was.Format(time.RFC3339), start.Format(time.RFC3339)),
			Status: api.InboxPendingApproval, Urgency: "NORMAL", ActionKind: api.CalendarPrep, TargetConnector: "gcal", TargetAccountLabel: label,
			ForegroundPrompt: "Reserve the approved private preparation block on my calendar.", DraftPayload: raw,
			SourceEvents: []string{}, CreatedAt: now.UTC(), ExpiresAt: prep}
		item.ActionHash, err = api.InboxActionHash(r.Owner, item)
		if err != nil {
			return err
		}
		if err = insertInbox(ctx, tx, r.Owner, item, &binding); err != nil {
			return err
		}
	}
	return nil
}

func dismissedInstances(ctx context.Context, tx *sql.Tx, owner api.Scope, calendar, candidates string) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT draft_payload#>>'{calendar,instance}'
		FROM proactive_inbox_items WHERE tenant_id=$1 AND user_id=$2 AND status='DISMISSED'
		AND action_kind='calendar_prep' AND draft_payload#>>'{calendar,calendar}'=$3
		AND $4::jsonb ? (draft_payload#>>'{calendar,instance}')`, owner.TenantID, owner.UserID, calendar, candidates)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, pgError(err)
		}
		out[key] = true
	}
	return out, pgError(rows.Err())
}

func pgCalendarResult(ctx context.Context, tx *sql.Tx, r contracts.Run, outcome string) error {
	conflict := outcome == api.PrepConflict
	if conflict {
		outcome = api.PrepStale
	}
	switch outcome {
	case api.PrepVerified, api.PrepStale, api.PrepFailed, api.PrepUncertain:
	default:
		return api.ErrInvalid
	}
	res, err := tx.ExecContext(ctx, `UPDATE proactive_inbox_items
    SET draft_payload=jsonb_set(draft_payload,'{calendar}',(draft_payload->'calendar') ||
       jsonb_build_object('outcome',$4::text) || CASE WHEN $5::boolean THEN '{"slot_conflict":true}'::jsonb ELSE '{}'::jsonb END)
    WHERE tenant_id=$1 AND user_id=$2 AND approval_run_id=$3 AND action_kind='calendar_prep'
      AND status='APPROVED' AND draft_payload ? 'calendar' AND draft_payload#>>'{calendar,outcome}' IS NULL
      AND (COALESCE(draft_payload#>>'{calendar,attempted}','false')='true')=($4 IN ('VERIFIED','UNCERTAIN'))`,
		r.Owner.TenantID, r.Owner.UserID, r.ID, outcome, conflict)
	if err != nil {
		return pgError(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return api.ErrForbidden
	}
	return nil
}
