package compliance

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

// AdmitExpiredDrillOwner retires one bounded batch of namespaces and feeds
// their owners into the same fenced, multi-plane erasure used by live owners.
// The namespace tombstone prevents delayed admissions from recreating data.
func AdmitExpiredDrillOwner(ctx context.Context, db *sql.DB, ttl time.Duration) (bool, error) {
	if c, ok := traffic.FromContext(ctx); ok && c.Class == traffic.DrillShadow {
		return false, api.ErrForbidden
	}
	if ttl < time.Millisecond {
		return false, api.ErrInvalid
	}
	retired, err := db.ExecContext(ctx, `WITH due AS (
		SELECT drill_id FROM drill_compartments WHERE NOT retired
		  AND created_at <= clock_timestamp()-($1*interval '1 millisecond')
		ORDER BY created_at,drill_id LIMIT 16 FOR UPDATE SKIP LOCKED)
		UPDATE drill_compartments c SET retired=true FROM due WHERE c.drill_id=due.drill_id`, ttl.Milliseconds())
	if err != nil {
		return false, err
	}
	n, err := retired.RowsAffected()
	if err != nil {
		return false, err
	}
	// The app can outlive its last user briefly while the erasure coordinator
	// removes that owner's sessions and callbacks. An empty retired app can
	// no longer admit new synthetic users under the namespace trigger.
	apps, err := db.ExecContext(ctx, `WITH stale AS (
		SELECT a.id FROM tenant_apps a JOIN drill_compartments c ON c.drill_id=a.drill_id
		WHERE c.retired AND a.traffic_class='DRILL_SHADOW'
		AND NOT EXISTS(SELECT FROM users u WHERE u.drill_id=c.drill_id)
		ORDER BY a.id LIMIT 16 FOR UPDATE OF a SKIP LOCKED)
		DELETE FROM tenant_apps a USING stale WHERE a.id=stale.id AND a.traffic_class='DRILL_SHADOW'`)
	if err != nil {
		return false, err
	}
	m, err := apps.RowsAffected()
	if err != nil {
		return false, err
	}
	var owner api.Scope
	var drillID string
	err = db.QueryRowContext(ctx, `SELECT convert_from(u.tenant_subject,'UTF8'),u.subject,u.drill_id
		FROM users u JOIN drill_compartments c ON c.drill_id=u.drill_id
		WHERE c.retired AND u.traffic_class='DRILL_SHADOW' AND NOT u.erasing
		ORDER BY c.created_at,c.drill_id,u.id LIMIT 1`).Scan(&owner.TenantID, &owner.UserID, &drillID)
	if errors.Is(err, sql.ErrNoRows) {
		return n+m > 0, nil
	}
	if err != nil {
		return false, err
	}
	compartment, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil || compartment.Class != traffic.DrillShadow || compartment.DrillID != drillID {
		return false, api.ErrForbidden
	}
	_, err = Request(ctx, db, owner)
	return true, err
}
