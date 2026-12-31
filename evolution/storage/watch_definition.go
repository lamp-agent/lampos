package storage

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
)

var errWatchBusy = errors.New("business canary skipped a busy definition")

const overdueBusinessCanary = `c.status='CANARY_ACTIVE' AND c.business_app_id IS NOT NULL
 AND c.updated_at<=statement_timestamp()-interval '500 milliseconds'`

const watchDefinition = `SELECT latest_version,evolution_policy FROM agent_definitions
 WHERE id=$1 AND owner_user_id=$2 AND status='ACTIVE' AND visibility IN ('PUBLIC','PRIVATE') FOR UPDATE`

func (s *Postgres) nextWatchWait(busy []subject) subject {
	return busy[(s.watchCursor.Add(1)-1)%uint64(len(busy))]
}

// A steady stream of admissions takes overlapping shared locks on the
// definition. SKIP LOCKED alone can miss that Agent indefinitely. Only a
// state-checked business canary that missed a watch interval may queue a
// writer. The advisory lock coalesces competing watchers. Authorization
// and all rollout decisions still run under the usual row locks.
func reserveWatchWait(ctx context.Context, tx *sql.Tx, v subject) (restore func() error, err error) {
	var previous int
	err = tx.QueryRowContext(ctx, `SELECT setting::int FROM pg_settings
		WHERE name='statement_timeout' AND EXISTS (
			SELECT FROM evolution_campaigns c JOIN evolution_agent_suites s
			  ON s.user_id=c.user_id AND s.agent_id=c.agent_id AND s.version=c.suite_version
			WHERE c.id=$1 AND `+overdueBusinessCanary+`
			  AND EXISTS (SELECT FROM jsonb_array_elements(s.cases) item WHERE jsonb_typeof(item->'state_check')='object'))
		AND pg_try_advisory_xact_lock(hashtextextended('lamp.evolution.watch.'||$1::uuid::text,0))`, v.id).Scan(&previous)
	if err != nil {
		return nil, err
	}
	// Bound the entire lock statement, even if several different readers
	// are holding it. Preserve stricter server and caller timeouts.
	const maxWaitMillis = 50
	if previous > 0 && previous <= maxWaitMillis {
		return nil, nil
	}
	setTimeout := func(ms int) error {
		_, err := tx.ExecContext(ctx, "SELECT set_config('statement_timeout',$1,true)", strconv.Itoa(ms))
		return err
	}
	if err := setTimeout(maxWaitMillis); err != nil {
		return nil, err
	}
	return func() error { return setTimeout(previous) }, nil
}

func lockWatchDefinition(ctx context.Context, tx *sql.Tx, v subject, wait bool, active *int, policy *[]byte) error {
	if !wait {
		return tx.QueryRowContext(ctx, watchDefinition+" SKIP LOCKED", v.agent, v.user).Scan(active, policy)
	}
	restore, err := reserveWatchWait(ctx, tx, v)
	if err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, watchDefinition, v.agent, v.user).Scan(active, policy); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var state interface{ SQLState() string }
		if errors.As(err, &state) && (state.SQLState() == "57014" || state.SQLState() == "55P03") {
			return sql.ErrNoRows // The caller rolls this transaction back.
		}
		return err
	}
	if restore != nil {
		return restore()
	}
	return nil
}
