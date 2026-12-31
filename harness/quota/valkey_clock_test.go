package quota

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const quotaWriteBudget = 3 * time.Second

// Simulate a ten-second forward wall-clock step immediately before a quota
// command. Only samples taken before the step are on the old time scale.
// The socket and server keep their real clocks throughout the test.
type quotaClockConn struct {
	net.Conn
	step   *atomic.Int64
	writes *atomic.Int32
}

func (c quotaClockConn) SetWriteDeadline(deadline time.Time) error {
	if step := c.step.Load(); step != 0 {
		c.writes.Add(1)
		if deadline.IsZero() {
			return fmt.Errorf("missing Valkey write deadline")
		}
		sampled := deadline.Add(-quotaWriteBudget).UnixNano()
		if sampled < step && time.Now().UnixNano() >= step {
			deadline = deadline.Add(-10 * time.Second)
		}
	}
	return c.Conn.SetWriteDeadline(deadline)
}

func TestValkeyQuotaDeadlineAfterClockStep(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("requires LAMP_TEST_VALKEY_ADDR")
	}
	var step atomic.Int64
	var writes atomic.Int32
	client := redis.NewClient(&redis.Options{
		Addr: addr, MaxRetries: -1, DialerRetries: 1, WriteTimeout: quotaWriteBudget,
		Dialer: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return quotaClockConn{conn, &step, &writes}, nil
		},
	})
	defer client.Close()
	ctx := t.Context()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	ledger := NewValkey(client)
	scope := Scope{Tenant: "tenant", App: fmt.Sprintf("step-%d", time.Now().UnixNano()),
		Agent: "worker", User: "owner", Run: "run", CreatedAt: time.Now().UTC()}
	step.Store(time.Now().UnixNano())
	r, err := ledger.Reserve(ctx, scope, Limits{AppDailyTokens: 50}, Charge{Operation: "chat", Prompt: 4, Output: 8})
	if err != nil {
		t.Fatalf("reserve after clock step: %v", err)
	}
	step.Store(time.Now().UnixNano())
	if err = ledger.Settle(ctx, r, 7); err != nil {
		t.Fatalf("settle after clock step: %v", err)
	}
	if writes.Load() == 0 {
		t.Fatal("quota commands did not exercise a socket write deadline")
	}
}
