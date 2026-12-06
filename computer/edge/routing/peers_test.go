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
	stopOld, err := dir.AdvertiseGateway(ctx, id, origin, DefaultDiscoveryTTL)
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
	if err := db.PExpire(ctx, peerKey(id), time.Millisecond).Err(); err != nil {
		t.Fatal(err)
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
	stopOld()
	if got, err := dir.GatewayURL(ctx, id); err != nil || got != origin {
		t.Fatalf("old replica removed successor: %q, %v", got, err)
	}
	if err := db.HSet(ctx, peerKey(id), "origin", "https://8.8.8.8").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.GatewayURL(ctx, id); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted corrupt directory origin: %v", err)
	}
}
