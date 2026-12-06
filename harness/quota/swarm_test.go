package quota

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/redis/go-redis/v9"
)

type swarmTestLedger interface {
	Ledger
	SwarmLedger
}

func testSwarmLedgers(t *testing.T, test func(*testing.T, swarmTestLedger)) {
	t.Helper()
	for _, driver := range []string{"memory", "valkey"} {
		t.Run(driver, func(t *testing.T) {
			var l swarmTestLedger = NewMemory()
			if driver == "valkey" {
				addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
				if addr == "" {
					t.Skip("requires LAMP_TEST_VALKEY_ADDR")
				}
				client := redis.NewClient(&redis.Options{Addr: addr})
				t.Cleanup(func() { client.Close() })
				l = NewValkey(client)
			}
			test(t, l)
		})
	}
}

func TestSwarmAllocationIsAtomicAndRedeemedOnce(t *testing.T) {
	testSwarmLedgers(t, func(t *testing.T, l swarmTestLedger) {
		ctx := t.Context()
		p := Scope{App: fmt.Sprintf("allocation-%d", time.Now().UnixNano()), Tenant: "tenant", User: "user", Agent: "parent", Run: "coordinator", CreatedAt: time.Now().UTC()}
		lim := Limits{AppDailyTokens: 100, UserDailyTokens: 100, MaxRunTokens: 100}
		add := func(id string, agent string, n int64) []Allocation {
			return []Allocation{{Run: id + "-a", Agent: agent, Tokens: n, AgentDaily: 99}, {Run: id + "-b", Agent: agent, Tokens: n, AgentDaily: 99}}
		}
		if e := l.ReserveSwarm(ctx, p, Limits{AgentDailyTokens: 79}, "source-limit", add("source-limit", "agent", 40)); !errors.Is(e, ErrQuotaExceeded) {
			t.Fatal("source Agent daily cap", e)
		}
		if e := l.ReserveSwarm(ctx, p, lim, "over", add("over", "agent", 50)); !errors.Is(e, ErrQuotaExceeded) {
			t.Fatal("destination agent daily cap", e)
		}
		var wg sync.WaitGroup
		var won atomic.Int32
		var win = make(chan string, 2)
		for _, id := range []string{"one", "two"} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				e := l.ReserveSwarm(ctx, p, lim, id, add(id, "agent", 40))
				if e == nil {
					win <- id
					won.Add(1)
				} else if !errors.Is(e, ErrQuotaExceeded) {
					t.Error(e)
				}
			}()
		}
		wg.Wait()
		if won.Load() != 1 {
			t.Fatal("overbooked or denied both groups", won.Load())
		}
		id := <-win
		children := add(id, "agent", 40)
		if err := l.ReserveSwarm(ctx, p, lim, id, children); err != nil {
			t.Fatal("replay", err)
		}
		child := p
		child.Run = children[0].Run
		child.Agent = "agent"
		got, err := l.Reserve(ctx, child, Limits{AppDailyTokens: 100, AgentDailyTokens: 99, MaxRunTokens: 40}, Charge{Operation: "actual", Prompt: 39, Output: 1})
		if err != nil || got.Output != 1 {
			t.Fatal("prepaid capacity was charged twice", err)
		}
		if err = l.Settle(ctx, got, 10); err != nil {
			t.Fatal(err)
		}
		for _, c := range children {
			child.Run = c.Run
			for range 2 {
				if err = l.SettleSwarmChild(ctx, child, p.Run); err != nil {
					t.Fatal(err)
				}
			}
		}
		next := add("retry", "agent", 45)
		next[0].AgentDaily = 100
		next[1].AgentDaily = 100
		if err = l.ReserveSwarm(ctx, p, lim, "retry", next); err != nil {
			t.Fatal("unused cap not released", err)
		}
		for range 2 {
			if err = l.AbortSwarm(ctx, p, "retry", next); err != nil {
				t.Fatal(err)
			}
		}
		if err = l.ReserveSwarm(ctx, p, lim, "retry", next); !errors.Is(err, api.ErrConflict) {
			t.Fatal("aborted receipt replayed", err)
		}
		got, err = l.Reserve(ctx, p, lim, Charge{Operation: "final", Prompt: 89, Output: 5})
		if err != nil || got.Output != 1 {
			t.Fatalf("parent expected 90 remaining: %+v, %v", got, err)
		}
	})
}

func TestSwarmAbortedBeforeReserveFencesDelayedWriter(t *testing.T) {
	testSwarmLedgers(t, func(t *testing.T, l swarmTestLedger) {
		ctx := t.Context()
		p := Scope{App: fmt.Sprintf("abandoned-%d", time.Now().UnixNano()), Tenant: "t", User: "u", Agent: "p", Run: "parent", CreatedAt: time.Now().UTC()}
		cs := []Allocation{{Run: "c", Agent: "a", Tokens: 90}}
		limits := Limits{AppDailyTokens: 100, MaxRunTokens: 100}
		if err := l.AbortSwarm(ctx, p, "orphan", cs); err != nil {
			t.Fatal(err)
		}
		if err := l.ReserveSwarm(ctx, p, limits, "orphan", cs); !errors.Is(err, api.ErrConflict) {
			t.Fatal("stale dispatch acquired credit", err)
		}
		if _, err := l.Reserve(ctx, p, limits, Charge{Operation: "legitimate", Prompt: 99, Output: 1}); err != nil {
			t.Fatal("orphan leaked daily credit", err)
		}
	})
}

func TestSwarmOverspentNestedChildSettlesDebtThroughAncestors(t *testing.T) {
	testSwarmLedgers(t, func(t *testing.T, l swarmTestLedger) {
		for _, late := range []bool{false, true} {
			t.Run(fmt.Sprintf("late_receipt_%v", late), func(t *testing.T) {
				ctx := t.Context()
				p := Scope{App: fmt.Sprintf("debt-%d", time.Now().UnixNano()), Tenant: "t", User: "u", Agent: "p", Run: "parent", CreatedAt: time.Now().UTC()}
				c := p
				c.Agent, c.Run = "c", "child"
				g := p
				g.Agent, g.Run = "g", "grandchild"
				limits := Limits{MaxRunTokens: 100}
				if err := l.ReserveSwarm(ctx, p, limits, "first", []Allocation{{Run: c.Run, Agent: c.Agent, Tokens: 60}}); err != nil {
					t.Fatal(err)
				}
				if err := l.ReserveSwarm(ctx, c, Limits{MaxRunTokens: 60}, "nested", []Allocation{{Run: g.Run, Agent: g.Agent, Tokens: 60}}); err != nil {
					t.Fatal(err)
				}
				if err := l.SettleSwarmChild(ctx, c, p.Run); !errors.Is(err, ErrSwarmChildrenRunning) {
					t.Fatal("settled a nested group before its late child", err)
				}
				hold, err := l.Reserve(ctx, g, Limits{MaxRunTokens: 60}, Charge{Operation: "paid", Prompt: 50, Output: 10})
				if err != nil {
					t.Fatal(err)
				}
				if !late {
					if err = l.Settle(ctx, hold, 85); !errors.Is(err, ErrQuotaExceeded) {
						t.Fatal("provider debt missing", err)
					}
				}
				for range 2 {
					if err = l.SettleSwarmChild(ctx, g, c.Run); err != nil {
						t.Fatal(err)
					}
					if err = l.SettleSwarmChild(ctx, c, p.Run); err != nil {
						t.Fatal(err)
					}
				}
				if late {
					for range 2 {
						if err = l.Settle(ctx, hold, 85); !errors.Is(err, ErrQuotaExceeded) {
							t.Fatal("late provider debt", err)
						}
					}
				}
				if _, err = l.Reserve(ctx, g, limits, Charge{Operation: "stale", Prompt: 1, Output: 1}); !errors.Is(err, ErrQuotaExceeded) {
					t.Fatal("settled child could reserve", err)
				}
				final, err := l.Reserve(ctx, p, limits, Charge{Operation: "final", Prompt: 12, Output: 20})
				if err != nil || final.Output != 3 {
					t.Fatalf("root has 15 tokens after 85 settled, got %d output, %v", final.Output, err)
				}
			})
		}
	})
}
