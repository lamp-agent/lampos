package pgstore

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestSwarmBarrier(t *testing.T) {
	storetest.ExerciseSwarmBarrier(t, func(t *testing.T) storetest.SwarmFixture {
		r, _ := isolatedDispatchPools(t)
		return storetest.SwarmFixture{
			Repo: r, Catalog: r.AgentRegistry(),
			// Move only this admitted group's deadline. The real reaper still decides
			// whether to wake the parent using its own clock and transactional fences.
			SetDeadline: func(groupID string, deadline time.Time) {
				t.Helper()
				var updated string
				if err := r.db.QueryRowContext(t.Context(),
					"UPDATE swarm_groups SET timeout_at=$2 WHERE id=$1 AND status='RUNNING' RETURNING id",
					groupID, deadline).Scan(&updated); err != nil || updated != groupID {
					t.Fatalf("set test swarm deadline: %q, %v", updated, err)
				}
			},
			RegressJoin: func(id string, want int) map[int]bool {
				t.Helper()
				orders := map[int]bool{}
				var count int
				if err := r.db.QueryRowContext(t.Context(), `UPDATE swarm_groups SET joined_at=created_at-interval '1 second'
 WHERE id=$1 RETURNING completed_member_count`, id).Scan(&count); err != nil || count != want {
					t.Fatalf("got %d barrier completions, want %d: %v", count, want, err)
				}
				rows, err := r.db.QueryContext(t.Context(), `SELECT completion_order FROM swarm_members
 WHERE swarm_group_id=$1 AND barrier_finished_at IS NOT NULL`, id)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				for rows.Next() {
					var order int
					if err = rows.Scan(&order); err != nil {
						t.Fatal(err)
					}
					if orders[order] {
						t.Fatalf("duplicate barrier order %d", order)
					}
					orders[order] = true
				}
				if err = rows.Err(); err != nil {
					t.Fatal(err)
				}
				return orders
			},
			ShiftEnqueue: func(groupID string) {
				t.Helper()
				// Each job was committed before this claim. Model its enqueue
				// clock reading being ahead of the worker after a backward step.
				res, err := r.db.ExecContext(t.Context(), "UPDATE swarm_budget_jobs SET queued_at=clock_timestamp()+interval '1 hour' WHERE group_id=$1 AND retry_at IS NULL", groupID)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := res.RowsAffected(); err != nil || n != 5 {
					t.Fatalf("unclaimed child settlements: %d, %v", n, err)
				}
			},
		}
	})
}
