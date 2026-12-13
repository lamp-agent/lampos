package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/pkg/runqueue"
)

var _ pulse.EventStatusReader = (*Store)(nil)

// EventStatus rechecks the original caller and current room access even when
// the subscription is canceled. No payload or instruction leaves Scheduler.
func (s *Store) EventStatus(ctx context.Context, c pulse.Caller, id string, q pulse.EventStatusQuery) (pulse.EventStatus, error) {
	var out pulse.EventStatus
	c, err := principal(c)
	if err != nil || !c.AnalysisOnly || c.ActorType != "HUMAN" {
		return out, api.ErrForbidden
	}
	if !api.ValidExternalID(q.ExternalEventID) || !api.ValidAgentID(q.AgentID) {
		return out, api.ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	t, _, err := s.read(ctx, tx, c, id, false)
	if err != nil {
		return out, err
	}
	if t.AgentID != q.AgentID {
		return out, pulse.ErrNotFound
	}
	// Read the subscription state and receipt in one snapshot, without
	// taking the trigger writer lock from ingest, firing or cancellation.
	// A pre-upgrade firing that could not be backfilled is indeterminate.
	// Never infer a cancellation from a missing run pointer alone.
	err = tx.QueryRowContext(ctx, `SELECT
		CASE
		    WHEN b.run_id IS NOT NULL THEN coalesce(r.status,'')
		    WHEN b.consumed_at IS NULL AND t.status='ACTIVE' THEN 'BUFFERED'
		    WHEN b.consumed_at IS NOT NULL AND t.status='CANCELED' AND NOT EXISTS (
		        SELECT FROM trigger_firings old WHERE old.trigger_id=t.id
		        AND CASE WHEN old.slot_key ~ '^batch:[0-9]+:[0-9]+$' THEN
		            b.seq_no BETWEEN split_part(old.slot_key,':',2)::numeric AND split_part(old.slot_key,':',3)::numeric
		        ELSE true END
		    ) THEN 'CANCELED'
		    ELSE ''
		END, coalesce(b.run_id::text,''), coalesce(b.batch_size,0)
		FROM trigger_event_buffer b JOIN triggers t ON t.id=b.trigger_id
		JOIN sessions s ON s.id=t.session_id JOIN dots d ON d.id=s.dot_id
		JOIN users u ON u.id=d.user_id AND u.subject=t.user_id AND NOT u.erasing
		LEFT JOIN trigger_firings f ON f.trigger_id=t.id AND f.run_id=b.run_id
		LEFT JOIN agent_runs r ON r.id=f.run_id AND r.session_id=t.session_id AND r.origin='PROACTIVE_EVENT_BATCH'
		    AND r.user_id=u.id AND r.dot_id=s.dot_id
		    AND r.traffic_class='LIVE' AND r.tenant_subject=convert_to(t.tenant_id,'UTF8')
		    AND r.input @> '{"analysis_only":true,"participant":{"actor_type":"HUMAN"}}'
		    AND r.input#>>'{participant,actor_id}'=t.actor_id
		WHERE b.trigger_id=$1 AND b.external_event_id=$2`, t.ID, q.ExternalEventID).
		Scan(&out.Status, &out.RunID, &out.BatchSize)
	if errors.Is(err, sql.ErrNoRows) {
		return pulse.EventStatus{}, pulse.ErrNotFound
	}
	if err != nil {
		return pulse.EventStatus{}, err
	}
	if !out.Valid() {
		return pulse.EventStatus{}, api.ErrUnavailable
	}
	if q.IncludeReview && (out.Status == "COMPLETED" || out.Status == "COMPLETED_SUPPRESSED") {
		// A terminal batch is immutable. Read the current review window only
		// when requested; never infer enrollment from successful delivery.
		appID := strings.TrimPrefix(c.Owner.TenantID, "app.")
		evidence, err := runqueue.ReadBriefingEvidence(ctx, tx, out.RunID, t.SessionID, appID, t.AgentID, false)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			out.ReviewState = pulse.ReviewIneligible
		case errors.Is(err, api.ErrConflict):
			// A torn checkpoint or missing publication is not proof of
			// ineligibility. Do not prompt the user or disclose a receipt.
			return pulse.EventStatus{}, api.ErrUnavailable
		case err != nil:
			return pulse.EventStatus{}, err
		case evidence.Expected != "":
			out.ReviewState = pulse.ReviewRecorded
		case evidence.Open:
			out.ReviewState = pulse.ReviewOpen
		default:
			out.ReviewState = pulse.ReviewClosed
		}
	}
	return out, nil
}
