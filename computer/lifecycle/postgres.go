package lifecycle

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

// Long guest operations hold renewable activity records. Only tier transitions
// pin a connection across the sequence of recoverable intermediate commits.
type Postgres struct{ db *sql.DB }

func NewPostgres(db *sql.DB) *Postgres { return &Postgres{db} }

type pgSession struct {
	conn interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}
	owner  api.Scope
	access Access
}

func (p *Postgres) Read(ctx context.Context, o api.Scope) (Record, error) {
	if err := o.Validate(); err != nil {
		return Record{}, err
	}
	if p.db == nil {
		return Record{}, api.ErrInvalid
	}
	return (pgSession{p.db, o, Shared}).Load(ctx)
}

func (p *Postgres) WithSandbox(ctx context.Context, o api.Scope, a Access, fn func(context.Context, Session) error) (err error) {
	if err = o.Validate(); err != nil {
		return err
	}
	if p.db == nil || fn == nil || a > TryExclusive {
		return api.ErrInvalid
	}
	key := wire.SandboxLockKey(o)
	if a == Shared {
		return p.visit(ctx, o, key, fn)
	}
	for {
		err = p.exclusive(ctx, o, key, a, fn)
		if a == TryExclusive || !errors.Is(err, errVisitors) {
			if errors.Is(err, errVisitors) {
				return ErrBusy
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

var errVisitors = errors.New("current sandbox visits")

func (p *Postgres) exclusive(ctx context.Context, o api.Scope, key int64, a Access, fn func(context.Context, Session) error) (err error) {
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	switch a {
	case Exclusive:
		_, err = conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", key)
	case TryExclusive:
		var ok bool
		err = conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&ok)
		if err == nil && !ok {
			return ErrBusy
		}
	}
	if err != nil {
		discard(conn)
		return err
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		var released bool
		e := conn.QueryRowContext(clean, "SELECT pg_advisory_unlock($1)", key).Scan(&released)
		if e != nil || !released {
			discard(conn)
			if e == nil {
				e = api.ErrConflict
			}
			err = errors.Join(err, e)
		}
	}()
	var busy bool
	err = conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM computer_sandbox_visits WHERE sandbox_id=$1 AND expires_at>clock_timestamp())`, wire.OwnerKey(o)).Scan(&busy)
	if err != nil {
		return err
	}
	if busy {
		return errVisitors
	}
	return fn(ctx, pgSession{conn, o, a})
}

func discard(c *sql.Conn) { _ = c.Raw(func(any) error { return driver.ErrBadConn }) }
func (s pgSession) Load(ctx context.Context) (r Record, err error) {
	var b []byte
	var last time.Time
	var active int
	err = s.conn.QueryRowContext(ctx, `SELECT record,last_activity,
(SELECT count(*) FROM computer_sandbox_visits v WHERE v.sandbox_id=s.sandbox_id AND expires_at>statement_timestamp())
FROM computer_cluster_sandboxes s WHERE sandbox_id=$1 AND owner_tenant=$2 AND owner_user=$3`, wire.OwnerKey(s.owner), s.owner.TenantID, s.owner.UserID).Scan(&b, &last, &active)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	if err != nil {
		return r, err
	}
	if err = json.Unmarshal(b, &r); err != nil {
		return r, err
	}
	if r.Owner != s.owner || r.SandboxID != wire.OwnerKey(s.owner) {
		return Record{}, api.ErrForbidden
	}
	r.LastActivity = last
	r.ActiveLeaseCount = active
	r.restorePhase()
	return r, nil
}
func nullableTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}
func (s pgSession) Save(ctx context.Context, r Record) error {
	if s.access == Shared || r.Owner != s.owner || r.SandboxID != wire.OwnerKey(s.owner) {
		return api.ErrForbidden
	}
	r.ActiveLeaseCount = 0 // Always derived from live rows in the same read snapshot.
	r.scheduleHold()
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	res, err := s.conn.ExecContext(ctx, `INSERT INTO computer_cluster_sandboxes(sandbox_id,owner_tenant,owner_user,tier,phase,gc_pending,last_activity,warm_at,next_check,record)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
ON CONFLICT(sandbox_id) DO UPDATE SET tier=EXCLUDED.tier,phase=EXCLUDED.phase,gc_pending=EXCLUDED.gc_pending,last_activity=GREATEST(computer_cluster_sandboxes.last_activity,EXCLUDED.last_activity),warm_at=EXCLUDED.warm_at,next_check=EXCLUDED.next_check,record=EXCLUDED.record
WHERE computer_cluster_sandboxes.owner_tenant=EXCLUDED.owner_tenant AND computer_cluster_sandboxes.owner_user=EXCLUDED.owner_user`,
		r.SandboxID, r.Owner.TenantID, r.Owner.UserID, r.Tier, r.Phase, r.PendingReset != "" || !r.SpeculativeUntil.IsZero() || len(r.Retired) > 0 || len(r.Releases) > 0, r.LastActivity, nullableTime(r.WarmAt), nullableTime(r.NextCheck), string(raw))
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return api.ErrConflict
	}
	return err
}
func (s pgSession) Touch(ctx context.Context, at time.Time) error {
	// A genuine visit adopts the guest even if the clock has not advanced.
	// Clear only the speculative part of the indexed cleanup obligation.
	result, err := s.conn.ExecContext(ctx, `UPDATE computer_cluster_sandboxes SET
last_activity=GREATEST(last_activity,$4),
record=CASE WHEN record ? 'speculative_until' THEN record-'speculative_until'-'speculative_cold'-'next_check' ELSE record END,
next_check=CASE WHEN record ? 'speculative_until' THEN NULL ELSE next_check END,
gc_pending=CASE WHEN record ? 'speculative_until' THEN record ?| ARRAY['retired','releases','pending_reset'] ELSE gc_pending END
WHERE sandbox_id=$1 AND owner_tenant=$2 AND owner_user=$3`, wire.OwnerKey(s.owner), s.owner.TenantID, s.owner.UserID, at)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrNotFound
	}
	return err
}
func (p *Postgres) Candidates(ctx context.Context, now, hotBefore, warmBefore time.Time, limit int) ([]api.Scope, error) {
	if limit < 1 || limit > 4096 {
		return nil, api.ErrInvalid
	}
	// One bounded sweep also recovers visit rows abandoned by a crashed
	// gateway, including a visit to a sandbox which was never created.
	// Use a single cutoff for this sweep so PostgreSQL can seek into the
	// expires_at index without scanning unexpired visits.
	if _, err := p.db.ExecContext(ctx, `WITH expired AS (SELECT sandbox_id,visit_id FROM computer_sandbox_visits WHERE expires_at<=statement_timestamp() ORDER BY expires_at LIMIT 1024 FOR UPDATE SKIP LOCKED) DELETE FROM computer_sandbox_visits AS v USING expired AS e WHERE v.sandbox_id=e.sandbox_id AND v.visit_id=e.visit_id`); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, `SELECT owner_tenant,owner_user FROM computer_cluster_sandboxes
WHERE (next_check IS NULL OR next_check<=$1) AND (phase<>'' OR gc_pending OR (tier='HOT' AND last_activity<=$2) OR (tier='WARM' AND warm_at<=$3))
AND NOT EXISTS (SELECT 1 FROM computer_sandbox_visits v WHERE v.sandbox_id=computer_cluster_sandboxes.sandbox_id AND v.expires_at>clock_timestamp())
ORDER BY next_check NULLS FIRST,sandbox_id LIMIT $4`, now, hotBefore, warmBefore, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var owners []api.Scope
	for rows.Next() {
		var o api.Scope
		if err = rows.Scan(&o.TenantID, &o.UserID); err != nil {
			return nil, err
		}
		owners = append(owners, o)
	}
	return owners, rows.Err()
}

func (p *Postgres) WarmOnNode(ctx context.Context, node string, now time.Time, limit int) ([]api.Scope, error) {
	if node == "" || limit < 1 || limit > 4096 {
		return nil, api.ErrInvalid
	}
	rows, err := p.db.QueryContext(ctx, `SELECT owner_tenant,owner_user FROM computer_cluster_sandboxes
WHERE tier='WARM' AND phase='' AND record->'current'->>'node_id'=$1 AND (next_check IS NULL OR next_check<=$2)
AND NOT EXISTS (SELECT 1 FROM computer_sandbox_visits v WHERE v.sandbox_id=computer_cluster_sandboxes.sandbox_id AND v.expires_at>clock_timestamp())
ORDER BY warm_at,sandbox_id LIMIT $3`, node, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var owners []api.Scope
	for rows.Next() {
		var owner api.Scope
		if err := rows.Scan(&owner.TenantID, &owner.UserID); err != nil {
			return nil, err
		}
		owners = append(owners, owner)
	}
	return owners, rows.Err()
}
