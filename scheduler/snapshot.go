package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
)

func normalizeSnapshot(spec *pulse.Spec) error {
	if spec.Snapshot == nil {
		return nil
	}
	snap := *spec.Snapshot
	if spec.Kind != pulse.Cron || (snap.Kind != pulse.SnapshotCalendar && snap.Kind != pulse.SnapshotGmail && snap.Kind != pulse.SnapshotCalendarPrep) ||
		!uuidPattern.MatchString(snap.ConnectionID) {
		return api.ErrInvalid
	}
	snap.ConnectionID = strings.ToLower(snap.ConnectionID)
	if snap.Kind == pulse.SnapshotCalendarPrep {
		snap.PrepConnectionID = strings.ToLower(snap.PrepConnectionID)
		if !uuidPattern.MatchString(snap.PrepConnectionID) || snap.ConnectionID == snap.PrepConnectionID {
			return api.ErrInvalid
		}
	} else if snap.PrepConnectionID != "" {
		return api.ErrInvalid
	}
	spec.Snapshot = &snap
	return nil
}

// Bind only owner-selected read-only accounts. This check shares the control
// transaction with session authorization and the trigger write. Runtime must
// recheck the current grant and trigger revision when a firing executes.
func bindSnapshot(ctx context.Context, tx *sql.Tx, c pulse.Caller, spec pulse.Spec) (any, error) {
	if spec.Snapshot == nil {
		return nil, nil
	}
	if c.Fence != nil || c.ActorType != "HUMAN" || c.ActorID != c.Owner.UserID || strings.HasPrefix(c.Owner.TenantID, "app.") {
		return nil, api.ErrForbidden
	}
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT o.scopes FROM sessions s
		JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
		JOIN user_oauth_connections o ON o.user_id=u.id
		WHERE s.id=$1 AND s.app_id IS NULL AND s.parent_session_id IS NULL AND s.traffic_class='LIVE'
		AND u.tenant_id=sha256(convert_to($2,'UTF8')) AND u.subject=$3 AND NOT u.erasing
		AND o.id=$4 AND o.provider='google' AND o.status='ACTIVE' FOR SHARE OF o`,
		spec.SessionID, c.Owner.TenantID, c.Owner.UserID, spec.Snapshot.ConnectionID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, api.ErrForbidden
	}
	if err != nil {
		return nil, err
	}
	var scopes []string
	if json.Unmarshal(raw, &scopes) != nil || spec.Snapshot.RequiredScope(scopes) == "" {
		return nil, api.ErrForbidden
	}
	if spec.Snapshot.Kind == pulse.SnapshotCalendarPrep {
		// The scheduler only validates metadata. It never acquires this token.
		err = tx.QueryRowContext(ctx, `SELECT w.scopes FROM user_oauth_connections w
       JOIN user_oauth_connections r ON w.user_id=r.user_id
       WHERE r.id=$1 AND w.id=$2 AND w.status='ACTIVE' AND w.provider='google' FOR SHARE OF w`,
			spec.Snapshot.ConnectionID, spec.Snapshot.PrepConnectionID).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, api.ErrForbidden
		}
		if err != nil {
			return nil, err
		}
		if json.Unmarshal(raw, &scopes) != nil || pulse.CalendarWriteScope(scopes) == "" {
			return nil, api.ErrForbidden
		}
	}
	encoded, err := json.Marshal(spec.Snapshot)
	return string(encoded), err
}
