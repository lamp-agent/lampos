package routing

import (
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/redis/go-redis/v9"
)

func TestValkeyPeerExpiryAndFencing(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR for gateway discovery")
	}
	db := redis.NewClient(&redis.Options{Addr: addr})
	defer db.Close()
	dir := NewValkeyDirectory(db)
	id := rand.Text()
	ctx := t.Context()
	const origin = "https://gw.internal"
	// Simulate a dead replica with its own connection. Expiring a live
	// registration races the heartbeat when the test process is paused.
	oldClient := redis.NewClient(&redis.Options{Addr: addr})
	defer oldClient.Close()
	stopOld, err := NewValkeyDirectory(oldClient).AdvertiseGateway(ctx, id, origin, DefaultDiscoveryTTL)
	if err != nil {
		t.Fatal(err)
	}
	defer stopOld()
	if stop, err := dir.AdvertiseGateway(ctx, id, origin, DefaultDiscoveryTTL); !errors.Is(err, api.ErrConflict) {
		if stop != nil {
			stop()
		}
		t.Fatalf("duplicate registration: %v", err)
	}
	if ttl := db.PTTL(ctx, peerKey(id)).Val(); ttl <= 0 || ttl > DefaultDiscoveryTTL {
		t.Fatalf("invalid registration TTL: %v", ttl)
	}
	key := []string{peerKey(id)}
	stale, err := db.HGet(ctx, key[0], "generation").Result()
	if err != nil || stale == "" {
		t.Fatalf("missing original generation: %v", err)
	}
	if err := oldClient.Close(); err != nil {
		t.Fatal(err)
	}
	stopOld()
	if set, err := db.PExpire(ctx, key[0], time.Millisecond).Result(); err != nil || !set {
		t.Fatalf("could not expire crashed replica: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, err := dir.GatewayURL(ctx, id)
		if errors.Is(err, ErrDisconnected) {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("registration failed to expire: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	stopNew, err := dir.AdvertiseGateway(ctx, id, origin, DefaultDiscoveryTTL)
	if err != nil {
		t.Fatal(err)
	}
	defer stopNew()
	// Delayed operations from the crashed replica must fail at Valkey,
	// even if the replacement uses the same ID and origin.
	if n, err := claimPeer.Run(ctx, db, key, stale, origin, DefaultDiscoveryTTL.Milliseconds()).Int(); err != nil || n != 0 {
		t.Fatalf("stale renewal accepted: %d, %v", n, err)
	}
	if n, err := removePeer.Run(ctx, db, key, stale).Int(); err != nil || n != 0 {
		t.Fatalf("stale removal accepted: %d, %v", n, err)
	}
	if got, err := dir.GatewayURL(ctx, id); err != nil || got != origin {
		t.Fatalf("old replica removed successor: %q, %v", got, err)
	}
	if err := db.HSet(ctx, peerKey(id), "origin", "https://8.8.8.8").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.GatewayURL(ctx, id); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted corrupt directory origin: %v", err)
	}
	stopNew()
	if _, err := dir.GatewayURL(ctx, id); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("live successor failed to unregister: %v", err)
	}
}
