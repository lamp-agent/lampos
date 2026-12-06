package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

// Postgres stores finished, immutable matrix reports for provisioned users.
type Postgres struct{ db *sql.DB }

var _ Repository = (*Postgres)(nil)

func NewPostgres(db *sql.DB) *Postgres { return &Postgres{db: db} }

const matrixFilter = "r.configuration->>'format'='lamp.eval.matrix.v1'"
const ownerLookup = "SELECT id FROM users WHERE tenant_id=$1 AND subject=$2"
const reportDigest = "encode(sha256(convert_to(($4::jsonb)::text,'UTF8')),'hex')"

func (p *Postgres) Save(ctx context.Context, owner api.Scope, r eval.RunResult) error {
	if err := validateOwner(owner); err != nil {
		return err
	}
	encoded, err := encodeRun(r)
	if err != nil {
		return err
	}
	// The header keeps original timestamp precision and metrics for inexpensive
	// listings. Trial arrays are stored once, in the original case-result table.
	head := r
	head.Variants = append([]eval.VariantResult(nil), r.Variants...)
	for i := range head.Variants {
		head.Variants[i].Trials = nil
	}
	header, err := json.Marshal(head)
	if err != nil {
		return err
	}
	tenant := sha256.Sum256([]byte(owner.TenantID))
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	const insert = `INSERT INTO eval_runs(id,user_id,suite,revision,configuration,status,started_at,finished_at)
        SELECT $3,u.id,$6,'matrix.v1',
            jsonb_build_object('format','lamp.eval.matrix.v1','report',$5::jsonb,'digest',` + reportDigest + `),
            CASE WHEN EXISTS (SELECT FROM jsonb_array_elements($4::jsonb->'variants') v,
                jsonb_array_elements(v->'trials') t WHERE t->>'status'<>'PASSED')
                THEN 'FAILED' ELSE 'PASSED' END,$7,$8
        FROM users u WHERE u.tenant_id=$1 AND u.subject=$2
        ON CONFLICT (id) DO NOTHING`
	// Convert JSON parameters to strings so database/sql drivers do not send bytea.
	full := string(encoded)
	res, err := tx.ExecContext(ctx, insert, tenant[:], owner.UserID, r.ID, full, string(header),
		r.Suite, r.StartedAt.Truncate(time.Microsecond), r.FinishedAt.Truncate(time.Microsecond))
	if err != nil {
		return fmt.Errorf("insert eval run: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		// Under READ COMMITTED a second statement sees a concurrent winner.
		// Look only inside the owner's namespace, also excluding legacy rows.
		const match = "SELECT r.configuration->>'digest'=" + reportDigest +
			" FROM eval_runs r WHERE r.user_id=(" + ownerLookup + ") AND r.id=$3 AND " + matrixFilter
		var equal bool
		if err := tx.QueryRowContext(ctx, match, tenant[:], owner.UserID, r.ID, full).Scan(&equal); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if !equal {
			return fmt.Errorf("%w: evaluation run already exists", api.ErrConflict)
		}
		return tx.Commit()
	}
	if _, err = tx.ExecContext(ctx, insertCases, r.ID, full); err != nil {
		return fmt.Errorf("insert eval cases: %w", err)
	}
	return tx.Commit()
}

// The old case-level duration is the sum of complete observations. For
// missing samples or totals outside the legacy bigint range it is NULL;
// individual millisecond observations remain available in their original units.
const insertCases = `WITH trials AS (
    SELECT v.n-1 AS variant_index, v.body->'variant'->>'name' AS variant,
           t.n-1 AS position, t.body AS trial,
           (t.body->'episode'->'metrics'->>'elapsed_ms')::numeric AS elapsed
    FROM jsonb_array_elements($2::jsonb->'variants') WITH ORDINALITY AS v(body,n)
    CROSS JOIN LATERAL jsonb_array_elements(v.body->'trials') WITH ORDINALITY AS t(body,n)
), cases AS (
    SELECT trial->>'case_id' AS case_id, bool_and(trial->>'status'='PASSED') AS passed,
           avg((trial->'grade'->>'score')::numeric) AS score,
           CASE WHEN count(elapsed)=count(*) AND round(sum(elapsed)*1000) BETWEEN 0 AND 9223372036854775807
               THEN round(sum(elapsed)*1000)::bigint END AS duration_us,
           jsonb_agg(jsonb_build_object('variant_index',variant_index,'variant',variant,
                    'position',position,'trial',trial) ORDER BY variant_index,position) AS evidence
    FROM trials GROUP BY trial->>'case_id'
) INSERT INTO eval_case_results(run_id,case_id,passed,score,duration_us,evidence)
SELECT $1,case_id,passed,score,duration_us,
       jsonb_build_object('duration_unknown',duration_us IS NULL,'trials',evidence) FROM cases`

func (p *Postgres) Get(ctx context.Context, owner api.Scope, id string) (eval.RunResult, error) {
	var r eval.RunResult
	if err := validateOwner(owner); err != nil {
		return r, err
	}
	if err := validateID(id); err != nil {
		return r, err
	}
	tenant := sha256.Sum256([]byte(owner.TenantID))
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	const where = "r.user_id=(" + ownerLookup + ") AND r.id=$3 AND " + matrixFilter
	var head []byte
	if err = tx.QueryRowContext(ctx, "SELECT r.configuration->'report' FROM eval_runs r WHERE "+where,
		tenant[:], owner.UserID, id).Scan(&head); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return r, ErrNotFound
		}
		return r, err
	}
	if err = json.Unmarshal(head, &r); err != nil {
		return eval.RunResult{}, err
	}
	const query = "SELECT t.variant_index,t.position,t.trial FROM eval_case_trials t JOIN eval_runs r ON r.id=t.run_id WHERE " +
		where + " ORDER BY t.variant_index,t.position"
	rows, err := tx.QueryContext(ctx, query, tenant[:], owner.UserID, id)
	if err != nil {
		return eval.RunResult{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var variant, pos int
		var raw []byte
		if err := rows.Scan(&variant, &pos, &raw); err != nil {
			return eval.RunResult{}, err
		}
		if variant < 0 || variant >= len(r.Variants) || pos != len(r.Variants[variant].Trials) {
			return eval.RunResult{}, errors.New("evaluation trial sequence is inconsistent")
		}
		var trial eval.TrialResult
		if err := json.Unmarshal(raw, &trial); err != nil {
			return eval.RunResult{}, err
		}
		r.Variants[variant].Trials = append(r.Variants[variant].Trials, trial)
	}
	if err := rows.Err(); err != nil {
		return eval.RunResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return eval.RunResult{}, err
	}
	return r, nil
}

func (p *Postgres) List(ctx context.Context, owner api.Scope, beforeID string, limit int) ([]Summary, error) {
	if err := validateList(owner, beforeID, limit); err != nil {
		return nil, err
	}
	tenant := sha256.Sum256([]byte(owner.TenantID))
	const filter = "r.user_id=(" + ownerLookup + ") AND " + matrixFilter
	query := "SELECT r.configuration->'report' FROM eval_runs r WHERE " + filter
	args := []any{tenant[:], owner.UserID, limit}
	if beforeID != "" {
		var cursor time.Time
		err := p.db.QueryRowContext(ctx, "SELECT r.started_at FROM eval_runs r WHERE "+filter+" AND r.id=$3", tenant[:], owner.UserID, beforeID).Scan(&cursor)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		query += " AND (r.started_at,r.id)<($4,$5)"
		args = append(args, cursor, beforeID)
	}
	rows, err := p.db.QueryContext(ctx, query+" ORDER BY r.started_at DESC,r.id DESC LIMIT $3", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Summary, 0)
	for rows.Next() {
		var raw []byte
		var header eval.RunResult
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &header); err != nil {
			return nil, err
		}
		result = append(result, summarize(header))
	}
	return result, rows.Err()
}
