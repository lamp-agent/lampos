package memstore

import (
	"testing"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestTraceTreeRequiresOriginalParticipantOnEveryNode(t *testing.T) {
	d := NewMemory()
	storetest.ExerciseTraceTreeParticipants(t, d, func(id string) {
		t.Helper()
		d.mu.Lock()
		r := d.runs[id]
		r.Status = contracts.RunQuarantined
		d.runs[id] = r
		d.mu.Unlock()
	})
}
