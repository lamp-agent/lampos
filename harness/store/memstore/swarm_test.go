package memstore

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestSwarmBarrier(t *testing.T) {
	storetest.ExerciseSwarmBarrier(t, func(t *testing.T) storetest.SwarmFixture {
		r := NewMemory()
		return storetest.SwarmFixture{
			Repo: r, Catalog: r.AgentRegistry(),
			// Move only this admitted group's deadline. The real reaper still decides
			// whether to wake the parent using its own clock and transactional fences.
			SetDeadline: func(groupID string, deadline time.Time) {
				t.Helper()
				r.mu.Lock()
				defer r.mu.Unlock()
				group := r.swarmGroups[groupID]
				if group == nil || group.Status != "RUNNING" {
					t.Fatal("missing running test swarm")
				}
				group.Timeout = deadline
			},
			RegressJoin: func(id string, want int) map[int]bool {
				t.Helper()
				orders := map[int]bool{}
				r.mu.Lock()
				defer r.mu.Unlock()
				g := r.swarmGroups[id]
				if len(g.completions) != want {
					t.Fatalf("got %d barrier completions, want %d", len(g.completions), want)
				}
				for _, member := range g.completions {
					orders[member.Order] = true
				}
				g.joinedAt = g.createdAt.Add(-time.Second)
				return orders
			},
		}
	})
}
