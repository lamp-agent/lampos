package extension

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestProjectionAdmissionBudget(t *testing.T) {
	// Saturate the shared VM pool without depending on the scheduler to
	// interrupt a particular expression at a particular instruction.
	for range cap(transformSlots) {
		transformSlots <- struct{}{}
	}
	defer func() {
		for range cap(transformSlots) {
			<-transformSlots
		}
	}()
	parent, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	result, err := Transform(parent, "input", []byte(`{}`))
	if result != nil || !errors.Is(err, context.DeadlineExceeded) || parent.Err() != nil {
		t.Fatalf("expected local deadline while waiting for VM, got %s, %v (parent %v)", result, err, parent.Err())
	}
}
