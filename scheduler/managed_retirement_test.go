package scheduler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/pulse"
)

func TestManagedStreamRetirement(t *testing.T) {
	for _, tc := range []struct{ name, revoke string }{
		{"disable", `UPDATE tenant_apps SET status='DISABLED' WHERE id='orders'`},
		{"erase", `UPDATE users SET erasing=true WHERE id=(SELECT developer_user_id FROM tenant_apps WHERE id='orders')`},
		{"detach", `UPDATE tenant_apps SET developer_user_id=NULL WHERE id='orders'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newManagedStreamFixture(t)
			ctx := t.Context()
			c := f.caller
			sid := f.room("DIRECT", "inbox", c)
			cl := gatewayClient(t, &Host{Control: &Store{DB: f.db}})
			create := func(op string, batch int) string {
				t.Helper()
				tr, err := cl.Create(ctx, c, pulse.Spec{SessionID: sid, AgentID: managedFixtureAgent,
					Kind: pulse.EventStream, Instruction: "Brief me.", OperationID: op,
					CoalesceWindowMS: 3600000, MaxBatchSize: batch})
				if err != nil {
					t.Fatal(err)
				}
				return tr.ID
			}
			locked := create("locked", 2)
			idle := create("empty", 2)
			buffered := create("future", 2)
			drained := create("consumed", 1)
			body := []byte(`{"external_event_id":"first","trigger_revision":1,"payload":{"state":"ready"}}`)
			for _, id := range []string{buffered, drained} {
				if _, err := cl.Ingest(ctx, c, id, body, ""); err != nil {
					t.Fatal(err)
				}
			}
			if stats, err := (Pulse{DB: f.db}).Tick(ctx); err != nil || stats.Fired != 1 || stats.ManagedStreamsRetired != 0 {
				t.Fatalf("healthy subscriptions: %+v, %v", stats, err)
			}
			f.exec(tc.revoke)
			// Revocation is effective even before the next cleanup tick.
			if _, err := cl.Ingest(ctx, c, idle, body, ""); !errors.Is(err, pulse.ErrNotFound) {
				t.Fatalf("admitted an event after revocation: %v", err)
			}
			tx, err := f.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.ExecContext(ctx, "SELECT id FROM triggers WHERE id=$1 FOR UPDATE", locked); err != nil {
				t.Fatal(err)
			}
			// Competing replicas skip the busy row. Each has one slot. A
			// restart must find the remaining work without any wake hint.
			var hints atomic.Int32
			check := func(replicas, want int) {
				t.Helper()
				life, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				type outcome struct {
					stats PulseStats
					err   error
				}
				results := make(chan outcome, replicas)
				for range replicas {
					go func() {
						p := Pulse{DB: f.db, BatchSize: 1, NotifyReady: func(context.Context) error {
							hints.Add(1)
							return nil
						}}
						stats, err := p.Tick(life)
						results <- outcome{stats, err}
					}()
				}
				retired := 0
				for range replicas {
					res := <-results
					if res.err != nil || res.stats.Fired != 0 || res.stats.ManagedStreamsRetired > 1 {
						t.Errorf("cleanup result %+v, error %v", res.stats, res.err)
					}
					retired += res.stats.ManagedStreamsRetired
				}
				if retired != want || hints.Load() != 0 {
					t.Fatalf("retired %d, want %d with no notifications, got %d hints", retired, want, hints.Load())
				}
			}
			check(3, 3)
			check(1, 0)
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			check(2, 1)
			check(1, 0)
			var ok bool
			err = f.db.QueryRowContext(ctx, `SELECT
				(SELECT count(*)=4 AND bool_and(status='CANCELED' AND revision=2 AND next_fire_at IS NULL)
				    FROM triggers WHERE session_id=$1)
				AND (SELECT count(*)=2 AND bool_and(payload IS NULL AND consumed_at IS NOT NULL)
				    FROM trigger_event_buffer)
				AND (SELECT count(*)=1 FROM trigger_firings WHERE trigger_id=$2)
				AND (SELECT count(*)=1 FROM agent_runs WHERE session_id=$1)`, sid, drained).Scan(&ok)
			if err != nil || !ok {
				t.Fatalf("subscriptions, receipts or prior admission changed unexpectedly: %v", err)
			}
		})
	}
}
