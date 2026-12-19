package pgstore

import (
	"testing"

	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestPostgresRunRecovery(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	storetest.ExerciseRunRecovery(t, a, b, func(id string) {
		expireCrashTestLease(t, a, id)
	})
}
