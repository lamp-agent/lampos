package memstore

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestMediaJobAtomicParkingFencingAndWake(t *testing.T) {
	db := NewMemory()
	storetest.ExerciseMediaFences(t, db, db, func(stale contracts.MediaJob) {
		t.Helper()
		db.mu.Lock()
		db.mediaJobs[stale.Operation].until = time.Now().Add(-time.Minute)
		db.mu.Unlock()
	})
}
