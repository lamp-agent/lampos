package store

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

type postgres struct{ db *sql.DB }

func NewPostgres(db *sql.DB) Store { return &postgres{db} }

func target(scope extension.Scope) (string, string) {
	if scope.AppID != "" {
		return "app", scope.AppID
	}
	return "agent", scope.AgentID
}

// A transaction advisory lock also covers an empty scope: locking existing
// rows alone permits two replicas to claim the first contribution. A collision
// in the lock hash only adds contention; every query uses the full scope.
func lock(ctx context.Context, tx *sql.Tx, scope extension.Scope, shared bool) error {
	kind, id := target(scope)
	fn := "pg_advisory_xact_lock"
	if shared {
		fn = "pg_advisory_xact_lock_shared"
	}
	_, err := tx.ExecContext(ctx, `SELECT `+fn+`(hashtextextended(jsonb_build_array(
        'lamp.extension_packages',$1::text,$2::text,$3::text)::text,0))`, scope.TenantID, kind, id)
	if err != nil {
		return fmt.Errorf("lock extension scope: %w", err)
	}
	return nil
}

// ListTx pins a scope in the caller's READ COMMITTED transaction until it has
// admitted the event. Use the same lock order if pinning more than one scope.
func ListTx(ctx context.Context, tx *sql.Tx, scope extension.Scope) ([]extension.Manifest, error) {
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	if err := lock(ctx, tx, scope, true); err != nil {
		return nil, err
	}
	return read(ctx, tx, scope, " FOR SHARE")
}

func (s *postgres) List(ctx context.Context, scope extension.Scope) ([]extension.Manifest, error) {
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	return read(ctx, s.db, scope, "")
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

const byScope = ` WHERE tenant_id=$1 AND scope_kind=$2 AND scope_id=$3`

func read(ctx context.Context, q queryer, scope extension.Scope, suffix string) ([]extension.Manifest, error) {
	kind, id := target(scope)
	rows, err := q.QueryContext(ctx, `SELECT package_id,manifest FROM extension_packages`+byScope+` ORDER BY package_id LIMIT $4`+suffix, scope.TenantID, kind, id, MaxPackages+1)
	if err != nil {
		return nil, fmt.Errorf("list extension packages: %w", err)
	}
	defer rows.Close()
	result := []extension.Manifest{}
	for rows.Next() {
		if len(result) >= MaxPackages {
			return nil, ErrConflict
		}
		var key string
		var b []byte
		if err := rows.Scan(&key, &b); err != nil {
			return nil, fmt.Errorf("scan extension package: %w", err)
		}
		m, err := decode(key, b)
		if err != nil {
			return nil, err
		}
		result = append(result, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read extension packages: %w", err)
	}
	return result, nil
}

func (s *postgres) write(ctx context.Context, scope extension.Scope, fn func(*sql.Tx, string, string) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("begin extension write: %w", err)
	}
	defer tx.Rollback()
	if err := lock(ctx, tx, scope, false); err != nil {
		return err
	}
	kind, id := target(scope)
	if err := fn(tx, kind, id); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit extension write: %w", err)
	}
	return nil
}

func (s *postgres) Install(ctx context.Context, scope extension.Scope, m extension.Manifest) error {
	b, err := encode(ctx, scope, m)
	if err != nil {
		return err
	}
	return s.write(ctx, scope, func(tx *sql.Tx, kind, id string) error {
		current, err := read(ctx, tx, scope, "")
		if err != nil {
			return err
		}
		if err = check(current, m); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO extension_packages(tenant_id,scope_kind,scope_id,package_id,manifest)
            VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,scope_kind,scope_id,package_id)
            DO UPDATE SET manifest=excluded.manifest,updated_at=clock_timestamp()
            WHERE extension_packages.manifest::text<>excluded.manifest::text`, scope.TenantID, kind, id, m.ID, string(b))
		if err != nil {
			return fmt.Errorf("install extension: %w", err)
		}
		return nil
	})
}

func (s *postgres) Remove(ctx context.Context, scope extension.Scope, id string) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	return s.write(ctx, scope, func(tx *sql.Tx, kind, targetID string) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM extension_packages`+byScope+` AND package_id=$4`, scope.TenantID, kind, targetID, id)
		if err != nil {
			return fmt.Errorf("remove extension: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("count removed extensions: %w", err)
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}
