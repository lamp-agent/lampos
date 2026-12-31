package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/pulse"
)

// A publisher holds the session while it rechecks the source trigger.
// Pause the competing control request at that exact boundary. NOWAIT makes
// the test independent of deadlock_timeout and of which backend is aborted.
func TestTriggerChangesWaitBehindPublication(t *testing.T) {
	db, caller, sid := fixture(t)
	control := Store{DB: db}
	for _, op := range []string{"redelivery", "edit", "cancel", "revision_changed"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			trigger, err := control.Create(ctx, caller, pulse.Spec{
				SessionID: sid, AgentID: "dot-default", Kind: pulse.EventStream, Instruction: "notice", MaxBatchSize: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			event := []byte(`{"external_event_id":"notice","trigger_revision":1,"payload":{"n":1}}`)
			if op == "redelivery" {
				if receipt, err := control.Ingest(ctx, caller, trigger.ID, event, ""); err != nil || receipt.Duplicate {
					t.Fatalf("initial receipt %+v: %v", receipt, err)
				}
			}
			publish, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer publish.Rollback()
			var locked string
			if err := publish.QueryRowContext(ctx, "SELECT id FROM sessions WHERE id=$1 FOR UPDATE", sid).Scan(&locked); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				var err error
				switch op {
				case "redelivery":
					var receipt pulse.Receipt
					receipt, err = control.Ingest(ctx, caller, trigger.ID, event, "")
					if err == nil && (!receipt.Duplicate || receipt.ExternalEventID != "notice") {
						err = errors.New("redelivery lost its receipt")
					}
				case "edit":
					spec := trigger.Spec
					spec.Instruction = "edited"
					_, err = control.Update(ctx, caller, trigger.ID, trigger.Revision, spec)
				case "cancel":
					err = control.Cancel(ctx, caller, trigger.ID, trigger.Revision)
				case "revision_changed":
					_, err = control.Ingest(ctx, caller, trigger.ID, event, "")
				}
				done <- err
			}()
			for {
				var blocked bool
				if err := publish.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_locks
					WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&blocked); err != nil {
					t.Fatal(err)
				}
				if blocked {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("control request finished before session unlock: %v", err)
				case <-time.After(5 * time.Millisecond):
				}
			}
			// Publication reads the trigger under SHARE. A calendar observation
			// must also be able to update it without waiting on this request.
			query := "SELECT id FROM triggers WHERE id=$1 FOR UPDATE NOWAIT"
			if op == "redelivery" {
				query = "SELECT id FROM triggers WHERE id=$1 FOR SHARE NOWAIT"
			}
			err = publish.QueryRowContext(ctx, query, trigger.ID).Scan(&locked)
			if err == nil && op == "revision_changed" {
				_, err = publish.ExecContext(ctx, "UPDATE triggers SET revision=revision+1 WHERE id=$1", trigger.ID)
			}
			if err != nil {
				t.Errorf("publication blocked by %s: %v", op, err)
				_ = publish.Rollback()
			} else if err = publish.Commit(); err != nil {
				t.Error(err)
			}
			err = <-done
			if op == "revision_changed" {
				if !errors.Is(err, pulse.ErrRevisionConflict) {
					t.Fatalf("stale event admitted after waiting for session: %v", err)
				}
				var buffered bool
				if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM trigger_event_buffer WHERE trigger_id=$1)", trigger.ID).Scan(&buffered); err != nil || buffered {
					t.Fatalf("unexpected receipt after revision change: %t, %v", buffered, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}
