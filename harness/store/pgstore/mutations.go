package pgstore

import (
	"context"
	"database/sql"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) BeginMutation(ctx context.Context, o api.Scope, sid string) (func(context.Context) error, error) {
	// A synchronous write owns an independent marker, even when it runs
	// under the same parent tool as another write. Durable jobs explicitly
	// use BeginJobMutation with their stable idempotency key instead.
	key := contracts.NewID()
	if err := p.BeginJobMutation(ctx, o, sid, key); err != nil {
		return nil, err
	}
	return func(done context.Context) error {
		return p.FinishJobMutation(done, o, sid, key)
	}, nil
}

const pgUnixMicros = "(EXTRACT(EPOCH FROM statement_timestamp())*1000000)"

// All identity predicates are applied to the same owner/session row as the
// generation read.
func (p *Postgres) mutationOwner(o api.Scope, sid string) (string, []any) {
	from := " FROM sessions s JOIN dots dot ON dot.id=s.dot_id JOIN users u ON u.id=dot.user_id"
	args := []any{sid, contracts.TenantDigest(o.TenantID), o.UserID}
	return from + " WHERE s.id=@ AND u.tenant_id=? AND u.subject=?", args
}

func (p *Postgres) MutationGeneration(ctx context.Context, o api.Scope, sid string) (uint64, bool, error) {
	if o.Validate() != nil || !contracts.ValidID(sid) {
		return 0, false, api.ErrInvalid
	}
	from, args := p.mutationOwner(o, sid)
	// Use one statement snapshot: a writer must not fit between reading
	// the generation and checking the outstanding operations.
	q := `SELECT u.mutation_gen,
		NOT EXISTS (SELECT 1 FROM speculative_mutations w WHERE w.user_id=u.id AND (w.expires_at_us IS NULL OR w.expires_at_us>` + pgUnixMicros + `))
		AND NOT EXISTS (SELECT 1 FROM session_timeline_operations t WHERE t.user_id=u.id AND t.state='PENDING')` + from + " AND s.status='ACTIVE'"
	var gen uint64
	var usable bool
	err := p.db.QueryRowContext(ctx, bindTimelineQuery(q), args...).Scan(&gen, &usable)
	return gen, usable, pgError(err)
}

func (p *Postgres) changeMutation(ctx context.Context, o api.Scope, sid, key string, opening bool, expiry time.Time) error {
	digest, err := contracts.JobMutationHash(sid, key)
	if err != nil || o.Validate() != nil {
		return api.ErrInvalid
	}
	from, args := p.mutationOwner(o, sid)
	// Serialize owner mutations before taking the foreign-key lock. Archived
	// session cleanup uses the same owner checks.
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var uid string
	if err := tx.QueryRowContext(ctx, bindTimelineQuery("SELECT u.id"+from+" FOR NO KEY UPDATE OF u"), args...).Scan(&uid); err != nil {
		return pgError(err)
	}
	q := "DELETE FROM speculative_mutations WHERE user_id=@ AND session_id=@ AND operation_hash=?"
	params := []any{uid, sid, digest[:]}
	if opening {
		var until any
		if !expiry.IsZero() {
			if !expiry.After(time.Now()) {
				return api.ErrInvalid
			}
			// Round up so storage precision never shortens the guaranteed fence.
			until = expiry.Add(time.Microsecond - time.Nanosecond).UnixMicro()
		}
		// Reclaim hard-expired desktop rows on the next write. Extending a
		// deadline replaces its row atomically, but can never shorten another
		// writer or retire an unbounded job.
		prune := "DELETE FROM speculative_mutations WHERE user_id=@ AND expires_at_us IS NOT NULL AND (expires_at_us<=" + pgUnixMicros + " OR (session_id=@ AND operation_hash=?"
		if until != nil {
			prune += " AND expires_at_us<?"
			params = append(params, until)
		}
		if _, err = tx.ExecContext(ctx, bindTimelineQuery(prune+"))"), params...); err != nil {
			return pgError(err)
		}
		params = []any{uid, sid, digest[:], until}
		q = "INSERT INTO speculative_mutations(user_id,session_id,operation_hash,expires_at_us) VALUES(@,@,?,?) ON CONFLICT DO NOTHING"
	}
	if _, err = tx.ExecContext(ctx, bindTimelineQuery(q), params...); err != nil {
		return pgError(err)
	}
	return pgError(tx.Commit())
}

func (p *Postgres) BeginJobMutation(ctx context.Context, o api.Scope, sid, key string) error {
	return p.changeMutation(ctx, o, sid, key, true, time.Time{})
}

func (p *Postgres) FinishJobMutation(ctx context.Context, o api.Scope, sid, key string) error {
	return p.changeMutation(ctx, o, sid, key, false, time.Time{})
}

func (p *Postgres) BeginBoundedMutation(ctx context.Context, o api.Scope, sid, key string, expiry time.Time) error {
	if expiry.IsZero() {
		return api.ErrInvalid
	}
	return p.changeMutation(ctx, o, sid, key, true, expiry)
}
