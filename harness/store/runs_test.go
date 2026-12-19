package store

import (
	"context"
	"testing"

	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

type runRepository = storetest.RunRepository

func newCrashTestRun(t *testing.T, ctx context.Context, repo runRepository) Run {
	t.Helper()
	return storetest.NewCrashTestRun(t, ctx, repo)
}

func requireCrashTestClaim(t *testing.T, ctx context.Context, repo RunStore, id string, count int) Run {
	t.Helper()
	return storetest.RequireCrashTestClaim(t, ctx, repo, id, count)
}
