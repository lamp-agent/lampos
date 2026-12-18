package evalhost

import (
	"context"
	"errors"

	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/store"
)

func nativeCrashStores(ctx context.Context, backend, dsn string) (crashRepo, crashRepo, func() error, error) {
	if backend == "" || backend == "hermetic" {
		db := store.NewMemory()
		return db, db, func() error { return nil }, nil
	}
	if backend != "postgres-valkey" || dsn == "" {
		return nil, nil, nil, errors.New("SQL crash evaluation requires a dedicated evaluation PostgreSQL DSN")
	}
	first, second, cleanup, err := gateway.OpenIsolatedEvalSchema(ctx, dsn)
	if err != nil {
		return nil, nil, nil, err
	}
	return store.NewPostgres(first), store.NewPostgres(second), cleanup, nil
}
