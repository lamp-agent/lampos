package memstore

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestBoundedMutationExpiry(t *testing.T) {
	db := NewMemory()
	storetest.ExerciseBoundedMutationExpiry(t, db, db, func(owner api.Scope, _ string, digest [32]byte) {
		t.Helper()
		db.mu.Lock()
		defer db.mu.Unlock()
		if w := db.mutations[owner].writers; !w[digest].IsZero() {
			w[digest] = time.Unix(1, 0)
		}
	})
}
