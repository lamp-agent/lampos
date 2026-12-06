package quota

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestAdmissionCheckSharesAllTiersWithoutCharging(t *testing.T) {
	for _, driver := range []string{"memory", "valkey"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			m := NewMemory()
			var ledger Ledger = m
			var client *redis.Client
			if driver == "valkey" {
				addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
				if addr == "" {
					t.Skip("requires Valkey")
				}
				client = redis.NewClient(&redis.Options{Addr: addr})
				defer client.Close()
				ledger = NewValkey(client)
			}
			for _, tier := range []string{"app", "agent", "user", "run", "steps", "tools"} {
				t.Run(tier, func(t *testing.T) {
					s := Scope{Tenant: "tenant", App: fmt.Sprintf("check-%s-%d", tier, time.Now().UnixNano()), Agent: "a", User: "actor", Run: "r", CreatedAt: time.Now()}
					l := Limits{}
					switch tier {
					case "app":
						l.AppDailyTokens = 10
					case "agent":
						l.AgentDailyTokens = 10
					case "user":
						l.UserDailyTokens = 10
					case "run":
						l.MaxRunTokens = 10
					case "steps":
						l.MaxRunSteps = 1
					case "tools":
						l.MaxRunToolCalls = 1
					}
					check := func(s Scope, exhausted bool) {
						t.Helper()
						err := ledger.Check(ctx, s, l)
						if exhausted && !errors.Is(err, ErrQuotaExceeded) || !exhausted && err != nil {
							t.Fatalf("tier=%s exhausted=%t err=%v", tier, exhausted, err)
						}
					}
					daily := s
					daily.Run, daily.CreatedAt = "", time.Time{}
					for range 4 {
						check(s, false)
						check(daily, false)
					}
					if client != nil {
						n, err := client.Exists(ctx, runKey(s), dayKey(s, time.Now().Unix()/86400)).Result()
						if err != nil || n != 0 {
							t.Fatalf("read-only probe allocated accounts: %d %v", n, err)
						}
					} else if m.runs[runKey(s)] != nil || m.days[dayKey(s, time.Now().Unix()/86400)] != nil {
						t.Fatal("probe populated the in-memory ledger")
					}
					charge := Charge{Operation: "one", Prompt: 9, Output: 1}
					if tier == "tools" {
						charge = Charge{Operation: "tool", Tool: true}
					}
					ticket, err := ledger.Reserve(ctx, s, l, charge)
					if err != nil {
						t.Fatal(err)
					}
					check(s, true)
					check(daily, tier == "app" || tier == "agent" || tier == "user")
					other := s
					other.Run = "other"
					if tier == "user" {
						other.User = "other"
					}
					if tier == "agent" {
						other.Agent = "other"
					}
					check(other, tier == "app")
					if tier != "tools" && tier != "steps" {
						if err := ledger.Settle(ctx, ticket, 6); err != nil {
							t.Fatal(err)
						}
						check(s, false)
						next, err := ledger.Reserve(ctx, s, l, Charge{Operation: "two", Output: 10})
						if err != nil || next.Output != 4 {
							t.Fatalf("admission probe spent settlement refund: %d %v", next.Output, err)
						}
					}
					canceled, stop := context.WithCancel(ctx)
					stop()
					if err := ledger.Check(canceled, s, l); !errors.Is(err, context.Canceled) {
						t.Fatalf("canceled probe %v", err)
					}
				})
			}
		})
	}
}
