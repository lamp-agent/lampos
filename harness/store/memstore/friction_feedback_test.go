package memstore

import (
	"testing"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestNegativeFeedback(t *testing.T) {
	db := NewMemory()
	storetest.ExerciseNegativeFeedback(t, db, db, func(r contracts.Run, ev contracts.RunEvent) {
		t.Helper()
		db.mu.Lock()
		defer db.mu.Unlock()
		db.streamLocked(r, ev)
	})
}
