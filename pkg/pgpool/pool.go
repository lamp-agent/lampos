// Package pgpool configures the PostgreSQL transaction pools owned by lamp services.
package pgpool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// DirectDSN is for session-bound LISTEN and advisory lock connections. When
// using a transaction proxy this must point at the same writable primary.
func DirectDSN(dsn string, getenv func(string) string) string {
	if direct := getenv("LAMP_POSTGRES_DIRECT_DSN"); strings.TrimSpace(direct) != "" {
		return direct
	}
	return dsn
}

// Validate checks the DSN and pool sizing without opening a connection.
func Validate(dsn string, limit int, getenv func(string) string) error {
	_, err := config(dsn, limit, getenv)
	return err
}

func config(dsn string, limit int, getenv func(string) string) (*pgxpool.Config, error) {
	if strings.TrimSpace(dsn) == "" || limit < 1 || limit > 65535 {
		return nil, errors.New("invalid PostgreSQL pool settings")
	}
	c, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// A parse error may contain the supplied connection string.
		return nil, errors.New("invalid PostgreSQL DSN")
	}
	count := func(name string, fallback int32) (int32, error) {
		value := getenv(name)
		if value == "" {
			return fallback, nil
		}
		n, err := strconv.ParseUint(value, 10, 16)
		if err != nil {
			return 0, fmt.Errorf("invalid %s", name)
		}
		return int32(n), nil
	}
	c.MaxConns, err = count("LAMP_PGPOOL_MAX_CONNS", int32(limit))
	if err != nil {
		return nil, err
	}
	c.MinConns, err = count("LAMP_PGPOOL_MIN_CONNS", min(2, c.MaxConns))
	if err != nil {
		return nil, err
	}
	if c.MaxConns == 0 || c.MinConns > c.MaxConns {
		return nil, errors.New("require 0 <= LAMP_PGPOOL_MIN_CONNS <= LAMP_PGPOOL_MAX_CONNS and a positive maximum")
	}
	c.MaxConnLifetime = 30 * time.Minute
	c.MaxConnLifetimeJitter = 5 * time.Minute
	for name, target := range map[string]*time.Duration{
		"LAMP_PGPOOL_MAX_CONN_LIFETIME":        &c.MaxConnLifetime,
		"LAMP_PGPOOL_MAX_CONN_LIFETIME_JITTER": &c.MaxConnLifetimeJitter,
	} {
		if value := getenv(name); value != "" {
			d, err := time.ParseDuration(value)
			if err != nil || d <= 0 || d > 365*24*time.Hour {
				return nil, fmt.Errorf("invalid %s", name)
			}
			*target = d
		}
	}
	switch getenv("LAMP_PGPOOL_QUERY_EXEC_MODE") {
	case "", "cache_describe":
		if c.ConnConfig.DescriptionCacheCapacity <= 0 {
			return nil, errors.New("cache_describe requires a positive description cache capacity")
		}
		c.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
	case "simple_protocol":
		c.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	default:
		return nil, errors.New("LAMP_PGPOOL_QUERY_EXEC_MODE must be cache_describe or simple_protocol")
	}
	return c, nil
}

// Open gives existing repositories a database/sql facade with one owner for
// idle sockets, lifetimes and background health checks. DB.Close also closes
// the underlying pgxpool, unlike a bare stdlib.OpenDBFromPool.
func Open(ctx context.Context, dsn string, limit int, getenv func(string) string) (*sql.DB, error) {
	cfg, err := config(dsn, limit, getenv)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("initialize PostgreSQL pool")
	}
	db := sql.OpenDB(&ownedConnector{Connector: stdlib.GetPoolConnector(pool), pool: pool})
	db.SetMaxIdleConns(0)
	db.SetMaxOpenConns(int(cfg.MaxConns))
	return db, nil
}

type ownedConnector struct {
	driver.Connector
	pool *pgxpool.Pool
}

func (c *ownedConnector) Close() error {
	c.pool.Close()
	return nil
}
