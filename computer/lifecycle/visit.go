package lifecycle

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

// Hold the shared transition fence until the new expiry commits. Without it,
// an update stalled at commit could resurrect a visit after an idle transition
// already observed its previous deadline and began destroying the instance.
func (p *Postgres) withVisitLock(ctx context.Context, key int64, fn func(*sql.Tx) error) error {
	if p.db == nil {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared($1)", key); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Postgres) visit(ctx context.Context, o api.Scope, key int64, fn func(context.Context, Session) error) (err error) {
	var id [16]byte
	_, _ = rand.Read(id[:])
	visit := hex.EncodeToString(id[:])
	box := wire.OwnerKey(o)
	err = p.withVisitLock(ctx, key, func(tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, `INSERT INTO computer_sandbox_visits(sandbox_id,visit_id,expires_at) VALUES($1,$2, clock_timestamp()+interval '30 seconds')`, box, visit)
		return e
	})
	if err != nil {
		return err
	}
	live, cancel := context.WithCancelCause(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-live.Done():
				return
			case <-ticker.C:
				renew, done := context.WithTimeout(live, 5*time.Second)
				err := p.withVisitLock(renew, key, func(tx *sql.Tx) error {
					res, err := tx.ExecContext(renew, `UPDATE computer_sandbox_visits SET expires_at=clock_timestamp()+interval '30 seconds' WHERE sandbox_id=$1 AND visit_id=$2 AND expires_at>clock_timestamp()`, box, visit)
					if err != nil {
						return err
					}
					rows, err := res.RowsAffected()
					if err == nil && rows != 1 {
						return api.ErrConflict
					}
					return err
				})
				done()
				if err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	defer func() {
		cause := context.Cause(live)
		cancel(nil)
		<-stopped
		clean, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer done()
		_, delErr := p.db.ExecContext(clean, `DELETE FROM computer_sandbox_visits WHERE sandbox_id=$1 AND visit_id=$2`, box, visit)
		err = errors.Join(err, cause, delErr)
	}()
	return fn(live, pgSession{p.db, o, Shared})
}
