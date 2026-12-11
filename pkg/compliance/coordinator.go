// Package compliance coordinates durable, scoped erasure. Only the scheduler
// executes the external operations. Runtime admits requests and reads results.
package compliance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
)

var ErrNotRequested = errors.New("erasure not requested")

type Status struct {
	JobID   string `json:"job_id"`
	Phase   string `json:"phase"`
	Receipt string `json:"erasure_receipt,omitempty"`
}

var phases = [...]string{"SANDBOX", "OBJECTS", "CACHE", "SQL", "RECEIPT", "COMPLETED"}

const hashSQL = "sha256(sha256(convert_to($1,'UTF8')) || convert_to($2,'UTF8'))"

// CheckAccess fences still-valid access tokens and presigned upload issuance.
func CheckAccess(ctx context.Context, db *sql.DB, owner api.Scope) error {
	return checkAccess(ctx, db, owner)
}

// LockActiveOwner serializes an external write with erasure admission. The
// caller holds the transaction until the bounded write has completed.
func LockActiveOwner(ctx context.Context, tx *sql.Tx, owner api.Scope) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, ownerLockSQL, owner.TenantID, owner.UserID); err != nil {
		return err
	}
	return checkAccess(ctx, tx, owner)
}

const ownerLockSQL = `SELECT pg_advisory_xact_lock(hashtextextended(encode(` + hashSQL + `,'hex'),26))`

func checkAccess(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, owner api.Scope) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	var denied bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM erasure_jobs WHERE owner_hash=`+hashSQL+`)`, owner.TenantID, owner.UserID).Scan(&denied); err != nil {
		return err
	}
	if denied {
		return api.ErrForbidden
	}
	return nil
}

func Lookup(ctx context.Context, db *sql.DB, owner api.Scope) (Status, error) {
	if err := owner.Validate(); err != nil {
		return Status{}, err
	}
	var s Status
	var step int
	err := db.QueryRowContext(ctx, `SELECT id,step,coalesce(receipt,'') FROM erasure_jobs WHERE owner_hash=`+hashSQL, owner.TenantID, owner.UserID).Scan(&s.JobID, &step, &s.Receipt)
	if errors.Is(err, sql.ErrNoRows) {
		return Status{}, ErrNotRequested
	}
	if err != nil {
		return Status{}, err
	}
	if step < 0 || step >= len(phases) {
		return Status{}, api.ErrConflict
	}
	s.Phase = phases[step]
	return s, nil
}

// Request and bootstrap serialize on the same subject lock, including when a
// client uploaded a file before the first session existed.
func Request(ctx context.Context, db *sql.DB, owner api.Scope) (Status, error) {
	if err := owner.Validate(); err != nil {
		return Status{}, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Status{}, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, ownerLockSQL, owner.TenantID, owner.UserID); err != nil {
		return Status{}, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO erasure_jobs(owner_hash,tenant_id,subject) VALUES(`+hashSQL+`,$1,$2) ON CONFLICT(owner_hash) DO NOTHING`, owner.TenantID, owner.UserID)
	if err != nil {
		return Status{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Status{}, err
	}
	if n == 1 {
		if err = FenceSQL(ctx, tx, owner); err != nil {
			return Status{}, fmt.Errorf("fence erasure: %w", err)
		}
	}
	if err = tx.Commit(); err != nil {
		return Status{}, err
	}
	return Lookup(ctx, db, owner)
}

type ErasureCoordinator struct {
	// OnCompleted receives only the opaque job ID after the signed receipt commits.
	OnCompleted           func(context.Context, string)
	DB                    *sql.DB
	Destroy               func(context.Context, api.Scope, string) error
	Objects, Cache, Views func(context.Context, api.Scope) error
	Signer                *identity.Authority
}

type claim struct {
	id    string
	owner api.Scope
	step  int
	epoch int64
}

// Claim at most one plane. No database connection is held across a remote call.
// All operations tolerate a lost response and reuse the original job UUID.
func (c *ErasureCoordinator) ProcessOne(ctx context.Context) (bool, error) {
	if c.DB == nil || c.Destroy == nil || c.Objects == nil || c.Cache == nil || c.Views == nil || c.Signer == nil {
		return false, errors.New("incomplete erasure configuration")
	}
	var j claim
	claimCtx, stopClaim := context.WithTimeout(ctx, 5*time.Second)
	err := c.DB.QueryRowContext(claimCtx, `WITH next AS (
  SELECT id FROM erasure_jobs WHERE completed_at IS NULL AND available_at<=clock_timestamp()
  AND (claim_until IS NULL OR claim_until<=clock_timestamp())
  ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE erasure_jobs e SET epoch=epoch+1,claim_until=clock_timestamp()+interval '10 minutes'
 FROM next WHERE next.id=e.id
 RETURNING e.id,e.step,e.epoch,coalesce(e.tenant_id,''),coalesce(e.subject,'')`).Scan(&j.id, &j.step, &j.epoch, &j.owner.TenantID, &j.owner.UserID)
	stopClaim()
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim erasure: %w", err)
	}
	work, cancel := context.WithTimeout(ctx, 9*time.Minute)
	defer cancel()
	if err = c.advance(work, j); err != nil {
		// A dead worker leaves a recoverable lease. A live failure backs off per
		// job without delaying other owners or recording sensitive diagnostics.
		retryCtx, stopRetry := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stopRetry()
		_, retryErr := c.DB.ExecContext(retryCtx, `UPDATE erasure_jobs SET attempts=attempts+1,
     available_at=clock_timestamp()+make_interval(secs=>least(900,1<<least(10,attempts))),
     claim_until=NULL WHERE id=$1 AND epoch=$2 AND step=$3 AND claim_until>clock_timestamp()`, j.id, j.epoch, j.step)
		return true, errors.Join(fmt.Errorf("erasure phase %s: %w", phases[j.step], err), retryErr)
	}
	return true, nil
}

func (c *ErasureCoordinator) advance(ctx context.Context, j claim) error {
	var err error
	switch j.step {
	case 0:
		err = c.Destroy(ctx, j.owner, j.id)
	case 1:
		err = c.Objects(ctx, j.owner)
	case 2:
		err = c.Cache(ctx, j.owner)
	case 3:
		err = c.Views(ctx, j.owner)
	case 4:
	default:
		return api.ErrConflict
	}
	if err != nil {
		return err
	}
	tx, err := c.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var now time.Time
	if err = tx.QueryRowContext(ctx, `SELECT clock_timestamp() FROM erasure_jobs WHERE id=$1 AND epoch=$2 AND step=$3 AND claim_until>clock_timestamp() FOR UPDATE`, j.id, j.epoch, j.step).Scan(&now); err != nil {
		return err
	}
	var receipt, completed any
	switch j.step {
	case 3:
		if err = PurgeSQL(ctx, tx, j.owner); err != nil {
			return err
		}
	case 4:
		at := now.UTC().Truncate(time.Second)
		completed = at
		receipt, err = c.Signer.SignErasureReceipt(j.id, at)
		if err != nil {
			return err
		}
	}
	// Five-minute presigned PUTs issued before admission must expire before
	// the first object sweep. Reserve an additional minute for in-flight writes.
	res, err := tx.ExecContext(ctx, `UPDATE erasure_jobs SET step=step+1,claim_until=NULL,attempts=0,
   available_at=clock_timestamp()+CASE WHEN step=0 THEN interval '6 minutes' ELSE interval '0' END,
   tenant_id=CASE WHEN step<3 THEN tenant_id END,subject=CASE WHEN step<3 THEN subject END,
   receipt=$4,completed_at=$5 WHERE id=$1 AND epoch=$2 AND step=$3 AND claim_until>clock_timestamp()`, j.id, j.epoch, j.step, receipt, completed)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return errors.Join(api.ErrConflict, e)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if j.step == 4 && c.OnCompleted != nil {
		c.OnCompleted(ctx, j.id)
	}
	return nil
}
