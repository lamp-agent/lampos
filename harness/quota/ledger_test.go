package quota

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestConcurrentTierReservationsAndSettlement(t *testing.T) {
	for _, driver := range []string{"memory", "valkey"} {
		t.Run(driver, func(t *testing.T) {
			var left, right Ledger
			left = NewMemory()
			right = left
			if driver == "valkey" {
				addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
				if addr == "" {
					t.Skip("requires LAMP_TEST_VALKEY_ADDR")
				}
				a := redis.NewClient(&redis.Options{Addr: addr})
				b := redis.NewClient(&redis.Options{Addr: addr})
				defer a.Close()
				defer b.Close()
				left = NewValkey(a)
				right = NewValkey(b)
			}
			ctx := t.Context()
			scope := Scope{App: fmt.Sprintf("quota-test-%d", time.Now().UnixNano()), Tenant: "tenant", Agent: "agent", User: "actor", Run: "run", CreatedAt: time.Now().UTC()}
			var wg sync.WaitGroup
			var admitted atomic.Int32
			for i := range 30 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					db := left
					if i%2 != 0 {
						db = right
					}
					s := scope
					s.Run = fmt.Sprint(i)
					_, err := db.Reserve(ctx, s, Limits{AppDailyTokens: 100}, Charge{Operation: "attempt", Prompt: 9, Output: 1})
					if err == nil {
						admitted.Add(1)
					} else if !errors.Is(err, ErrQuotaExceeded) {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
			if admitted.Load() != 10 {
				t.Fatalf("admitted %d", admitted.Load())
			}

			for _, tier := range []string{"app", "agent", "user", "run"} {
				t.Run(tier, func(t *testing.T) {
					s := scope
					s.App += tier
					l := Limits{}
					switch tier {
					case "app":
						l.AppDailyTokens = 50
					case "agent":
						l.AgentDailyTokens = 50
					case "user":
						l.UserDailyTokens = 50
					default:
						l.MaxRunTokens = 50
					}
					c := Charge{Operation: "one", Prompt: 9, Output: 100}
					first, err := left.Reserve(ctx, s, l, c)
					if err != nil || first.Output != 41 {
						t.Fatal(first, err)
					}
					retry, err := right.Reserve(ctx, s, l, c)
					if err != nil || first != retry {
						t.Fatal(retry, err)
					}
					block := func(op string) error {
						_, err := right.Reserve(ctx, s, l, Charge{Operation: op, Prompt: 0, Output: 1})
						return err
					}
					if err := block("two"); !errors.Is(err, ErrQuotaExceeded) {
						t.Fatal("duplicate spent reserved balance", err)
					}
					for _, db := range []Ledger{left, right} {
						if err := db.Settle(ctx, first, 12); err != nil {
							t.Fatal(err)
						}
					}
					two, err := right.Reserve(ctx, s, l, Charge{Operation: "two", Prompt: 8, Output: 100})
					if err != nil || two.Output != 30 {
						t.Fatal(two, err)
					}
					next := s
					switch tier {
					case "app":
						next.App += "other"
					case "agent":
						next.Agent += "other"
						next.Run += "other"
					case "user":
						next.User += "other"
						next.Run += "other"
					case "run":
						next.Run += "other"
					}
					_, err = left.Reserve(ctx, next, l, c)
					if err != nil {
						t.Fatal("wrong scope charged", err)
					}
				})
			}
			s := scope
			s.App += "counts"
			l := Limits{MaxRunToolCalls: 1, MaxRunSteps: 1}
			for _, db := range []Ledger{left, right} {
				if _, err := db.Reserve(ctx, s, l, Charge{Operation: "stable", Tool: true}); err != nil {
					t.Fatal(err)
				}
			}
			for _, c := range []Charge{{Operation: "next", Tool: true}, {Operation: "step2"}} {
				if !c.Tool {
					if _, err := right.Reserve(ctx, s, l, Charge{Operation: "step1"}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := left.Reserve(ctx, s, l, c); !errors.Is(err, ErrQuotaExceeded) {
					t.Fatal(c, err)
				}
			}
		})
	}
}

func TestDayBoundaryUsesReservationDateAndExpiredRunCannotReset(t *testing.T) {
	db := NewMemory()
	now := time.Date(2026, 2, 1, 23, 59, 59, 0, time.UTC)
	db.now = func() time.Time { return now }
	s := Scope{Tenant: "t", Agent: "a", User: "u", Run: "r", CreatedAt: now}
	l := Limits{AppDailyTokens: 100, MaxRunTokens: 125}
	first, err := db.Reserve(context.Background(), s, l, Charge{Operation: "before", Prompt: 10, Output: 90})
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	two, err := db.Reserve(t.Context(), s, l, Charge{Operation: "after", Prompt: 10, Output: 30})
	if err != nil || two.Output != 15 {
		t.Fatal(err, two)
	}
	if err = db.Settle(t.Context(), first, 15); err != nil {
		t.Fatal(err)
	}
	third, err := db.Reserve(t.Context(), s, l, Charge{Operation: "later", Prompt: 5, Output: 100})
	if err != nil || third.Output != 70 {
		t.Fatal(err, third)
	}
	now = now.Add(retention + time.Second)
	if _, err = db.Reserve(t.Context(), s, l, Charge{Operation: "cannot reset", Output: 1}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatal(err)
	}
}
