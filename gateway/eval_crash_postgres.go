package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

func nativeCrashStores(ctx context.Context, backend, dsn string) (crashRepo, crashRepo, func() error, error) {
	if backend == "" || backend == "hermetic" {
		db := store.NewMemory()
		return db, db, func() error { return nil }, nil
	}
	if backend != "postgres-valkey" || dsn == "" {
		return nil, nil, nil, errors.New("SQL crash evaluation requires a dedicated evaluation PostgreSQL DSN")
	}
	first, second, cleanup, err := isolatedEvalSchema(ctx, dsn)
	if err != nil {
		return nil, nil, nil, err
	}
	return store.NewPostgres(first), store.NewPostgres(second), cleanup, nil
}

func isolatedEvalSchema(ctx context.Context, dsn string) (*sql.DB, *sql.DB, func() error, error) {
	return openEvalSchema(ctx, dsn, false)
}

func openEvalSchema(ctx context.Context, dsn string, arena bool) (*sql.DB, *sql.DB, func() error, error) {
	dir := os.Getenv("LAMP_EVAL_MIGRATIONS_DIR")
	if dir == "" {
		dir = filepath.Join("deploy", "postgres", "migrations")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("list crash evaluation migrations: %w", err)
	}
	var migrations [][]byte
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".up.sql") {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("load crash evaluation migration %s: %w", name, err)
		}
		migrations = append(migrations, body)
	}
	if len(migrations) == 0 {
		return nil, nil, nil, errors.New("no crash evaluation migrations found")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, nil, nil, errors.New("invalid evaluation PostgreSQL connection configuration")
	}
	var vector bool
	if err = admin.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='vector' AND n.nspname='public')`).Scan(&vector); err != nil || !vector {
		admin.Close()
		return nil, nil, nil, errors.New("dedicated evaluation PostgreSQL database with the public vector extension is required")
	}
	schema := "lamp_eval_crash_" + strings.ReplaceAll(newUUID(), "-", "")
	dropSchema := func(ctx context.Context) error {
		_, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE")
		return err
	}
	if arena {
		schema = "lamp_arena_" + strings.ReplaceAll(newUUID(), "-", "")
		dropSchema, err = createArenaSchema(ctx, admin, schema)
	} else {
		_, err = admin.ExecContext(ctx, "CREATE SCHEMA "+schema)
	}
	if err != nil {
		admin.Close()
		return nil, nil, nil, err
	}
	var pools []*sql.DB
	// The identifier consists exclusively of the constant prefix and our own
	// generated hex UUID. Only this trial's schema is ever dropped.
	cleanup := func() error {
		var err error
		for _, p := range pools {
			err = errors.Join(err, p.Close())
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return errors.Join(err, dropSchema(ctx), admin.Close())
	}
	fail := func(err error) (*sql.DB, *sql.DB, func() error, error) {
		return nil, nil, nil, errors.Join(err, cleanup())
	}
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, parseErr := url.Parse(dsn)
		if parseErr != nil {
			return fail(errors.New("invalid evaluation PostgreSQL URL"))
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		if arena {
			q.Set("application_name", schema)
		}
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
		if arena {
			dsn += " application_name=" + schema
		}
	}
	for range 2 {
		p, openErr := sql.Open("postgres", dsn)
		if openErr != nil {
			return fail(errors.New("invalid isolated PostgreSQL connection configuration"))
		}
		pools = append(pools, p)
	}
	for _, body := range migrations {
		if err := pgpool.ApplyMigration(ctx, pools[0], body); err != nil {
			return fail(err)
		}
	}
	for _, p := range pools {
		if err := lifecycle.CheckSchema(ctx, p, "postgres"); err != nil {
			return fail(err)
		}
		var isolated bool
		if err := p.QueryRowContext(ctx, `SELECT current_schema()=$1 AND to_regclass('agent_runs')=to_regclass(format('%I.agent_runs',$1::text))`, schema).Scan(&isolated); err != nil || !isolated {
			return fail(errors.New("refusing to claim from a non-isolated evaluation run table"))
		}
	}
	return pools[0], pools[1], cleanup, nil
}
