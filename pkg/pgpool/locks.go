package pgpool

import (
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// LockPoolConfig sizes the separate, session-bound connection pool. The
// budget excludes transaction pools, listeners and operational reserves.
type LockPoolConfig struct {
	MaxConns    int
	WaitTimeout time.Duration
}

// LockSettings divides a static budget by the peak number of concurrent
// lock-owning processes, including rolling updates. Never round up or let
// database/sql interpret an undersized budget as an unlimited pool.
func LockSettings(getenv func(string) string) (LockPoolConfig, error) {
	cfg := LockPoolConfig{MaxConns: 32}
	var budget, replicas int
	for _, setting := range []struct {
		name string
		dst  *int
	}{
		{"LAMP_PG_LOCK_POOL_MAX_CONNS", &cfg.MaxConns},
		{"LAMP_PG_LOCK_POOL_BUDGET", &budget},
		{"LAMP_PG_LOCK_POOL_REPLICAS", &replicas},
	} {
		if value := getenv(setting.name); value != "" {
			n, err := strconv.ParseUint(value, 10, 16)
			if err != nil || n == 0 {
				return LockPoolConfig{}, fmt.Errorf("invalid %s: expected 1..65535", setting.name)
			}
			*setting.dst = int(n)
		}
	}
	if budget != 0 || replicas != 0 {
		if replicas == 0 || budget < replicas {
			return LockPoolConfig{}, errors.New("require LAMP_PG_LOCK_POOL_BUDGET >= LAMP_PG_LOCK_POOL_REPLICAS >= 1")
		}
		cfg.MaxConns = min(cfg.MaxConns, budget/replicas)
	}
	if value := getenv("LAMP_PG_LOCK_POOL_WAIT_TIMEOUT"); value != "" {
		d, err := time.ParseDuration(value)
		if err != nil || d < time.Millisecond || d > time.Hour {
			return LockPoolConfig{}, errors.New("invalid LAMP_PG_LOCK_POOL_WAIT_TIMEOUT: expected 1ms..1h")
		}
		cfg.WaitTimeout = d
	}
	return cfg, nil
}

func (c LockPoolConfig) Configure(db *sql.DB) {
	db.SetMaxOpenConns(c.MaxConns)
	db.SetMaxIdleConns(min(4, c.MaxConns))
}
