package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// Postgres works with the writable primary that owns agent run commits.
type Postgres struct {
	DB   *sql.DB
	keys *envelope.KeyRing
}

const claimRows = `WITH ready AS MATERIALIZED (
    SELECT event_id FROM outbox_events
    WHERE state IN ('PENDING','IN_FLIGHT') AND (available_at IS NULL OR available_at<=statement_timestamp())
      AND ($4::text='' OR (traffic_class='DRILL_SHADOW' AND drill_id=$4))
      AND ($5 OR traffic_class<>'LIVE')
    ORDER BY coalesce(available_at,created_at),event_id LIMIT $1 FOR UPDATE SKIP LOCKED
), leased AS (
    UPDATE outbox_events e SET
       state=CASE WHEN e.attempts-e.deferred_attempts >= $3 THEN 'DEAD_LETTER' ELSE 'IN_FLIGHT' END,
       last_error=CASE WHEN e.attempts-e.deferred_attempts >= $3 THEN 'lease_expired' ELSE '' END,
       attempts=CASE WHEN e.attempts-e.deferred_attempts >= $3 THEN e.attempts ELSE e.attempts+1 END,
       available_at=statement_timestamp()+$2::bigint*interval '1 microsecond'
    FROM ready WHERE e.event_id=ready.event_id RETURNING e.*
) SELECT event_id, COALESCE(app_id,''), agent_id, session_id, external_session_key, trigger_external_message_id,
   run_id,event_type,payload,created_at,endpoint,attempts,trace_parent,trace_state,COALESCE(a2a_push_id::text,''),traffic_class,drill_id,deferred_attempts
   FROM leased WHERE state='IN_FLIGHT'`

func (p Postgres) Claim(ctx context.Context, count int, lease time.Duration, maxAttempts int) ([]Claim, error) {
	var drillID string
	if scope, ok := traffic.FromContext(ctx); ok && scope.Class == traffic.DrillShadow {
		drillID = scope.DrillID
	}
	rows, err := p.DB.QueryContext(ctx, claimRows, count, lease.Microseconds(), maxAttempts, drillID, defcon.Current() < defcon.SafeReadonly)
	if err != nil {
		return nil, fmt.Errorf("claim outbox events: %w", err)
	}
	defer rows.Close()
	var out []Claim
	for rows.Next() {
		var c Claim
		if err := rows.Scan(&c.ID, &c.AppID, &c.AgentID, &c.SessionID, &c.ExternalSessionKey, &c.TriggerExternalMessageID,
			&c.RunID, &c.Type, &c.Payload, &c.CreatedAt, &c.Endpoint, &c.Attempt, &c.TraceParent, &c.TraceState, &c.PushID, &c.TrafficClass, &c.DrillID, &c.deferred); err != nil {
			return nil, err
		}
		c.CreatedAt = c.CreatedAt.UTC()
		out = append(out, c)
	}
	return out, rows.Err()
}

var ErrStaleClaim = errors.New("outbox claim no longer active")

func (p Postgres) CaptureDrillWebhook(ctx context.Context, c Claim) error {
	// A stale dispatcher cannot insert a receipt. An insert failure rolls back
	// the acknowledgement. Neither the payload nor the drill ID is taken from
	// the caller's copy of the event.
	result, err := p.DB.ExecContext(ctx, `WITH captured AS (
	    UPDATE outbox_events SET state='DELIVERED',last_error='',available_at=statement_timestamp()
	    WHERE event_id=$1 AND attempts=$2 AND traffic_class='DRILL_SHADOW' AND drill_id=$3
	      AND state='IN_FLIGHT' AND available_at>statement_timestamp()
	    RETURNING event_id,drill_id,event_type,payload
	) INSERT INTO drill_webhook_receipts(event_id,drill_id,event_type,payload)
	  SELECT event_id,drill_id,event_type,payload FROM captured`, c.ID, c.Attempt, c.DrillID)
	if err != nil {
		return fmt.Errorf("record drill webhook: %w", err)
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return ErrStaleClaim
	}
	return err
}

// ReadDrillWebhook looks up a captured event by compartment and immutable
// event ID. It never loads a callback destination or subscription secret.
func (p Postgres) ReadDrillWebhook(ctx context.Context, drillID, eventID string) (wire.Event, bool, error) {
	if !canInspectDrill(ctx, drillID) {
		return wire.Event{}, false, traffic.ErrChaosOnRealUserForbidden
	}
	var e wire.Event
	err := p.DB.QueryRowContext(ctx, `SELECT e.event_id,coalesce(e.app_id,''),e.agent_id,e.session_id,
	    e.external_session_key,e.trigger_external_message_id,e.run_id,d.event_type,d.payload,e.created_at,
	    coalesce(e.a2a_push_id::text,''),e.traffic_class,d.drill_id
	    FROM drill_webhook_receipts d JOIN outbox_events e USING(event_id,drill_id)
	    JOIN drill_compartments c ON c.drill_id=d.drill_id AND NOT c.retired
	    WHERE d.event_id=$1 AND d.drill_id=$2 AND e.traffic_class='DRILL_SHADOW'`, eventID, drillID).
		Scan(&e.ID, &e.AppID, &e.AgentID, &e.SessionID, &e.ExternalSessionKey, &e.TriggerExternalMessageID,
			&e.RunID, &e.Type, &e.Payload, &e.CreatedAt, &e.PushID, &e.TrafficClass, &e.DrillID)
	if errors.Is(err, sql.ErrNoRows) {
		return wire.Event{}, false, nil
	}
	if err != nil {
		return wire.Event{}, false, fmt.Errorf("inspect drill webhook: %w", err)
	}
	e.CreatedAt = e.CreatedAt.UTC()
	return e, true, nil
}

func (p Postgres) Finish(ctx context.Context, c Claim, o Outcome) error {
	result, err := p.DB.ExecContext(ctx, `UPDATE outbox_events SET state=$3,last_error=$4,
 deferred_attempts=deferred_attempts+CASE WHEN $3='PENDING' AND $4='maintenance_mode' THEN 1 ELSE 0 END,
	available_at=statement_timestamp()+$5::bigint*interval '1 microsecond'
	WHERE event_id=$1 AND attempts=$2 AND state='IN_FLIGHT' AND available_at>statement_timestamp()
	    AND (traffic_class='LIVE' OR $3<>'DELIVERED')`, c.ID, c.Attempt, o.State, o.Code, o.Delay.Microseconds())
	if err != nil {
		return fmt.Errorf("settle outbox attempt: %w", err)
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return ErrStaleClaim
	}
	return err
}
