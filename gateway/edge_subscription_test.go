package gateway

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestEdgeRevocationSubscriptionRetriesBeforeAdmission(t *testing.T) {
	addr := edgeTestValkey(t)
	var dials atomic.Int32
	client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, DialerRetries: 1, Dialer: func(ctx context.Context, network, address string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return nil, errors.New("simulated restart")
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}})
	defer client.Close()
	pub, err := subscribeEdgeRevocations(t.Context(), client)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	if dials.Load() < 2 {
		t.Fatal("subscription accepted without reconnect")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if p, err := subscribeEdgeRevocations(ctx, client); p != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("admitted after cancellation", err)
	}
}
