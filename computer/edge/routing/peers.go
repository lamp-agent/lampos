package routing

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/redis/go-redis/v9"
)

const DefaultDiscoveryTTL = 30 * time.Second

// ValidateGatewayURL applies to configured and discovered origins. The caller
// must also restrict the actual dialed address after resolving a DNS name.
func ValidateGatewayURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") || u.RawPath != "" || u.Path != "" && u.Path != "/" {
		return fmt.Errorf("%w: invalid internal edge gateway", api.ErrInvalid)
	}
	ip, ipErr := netip.ParseAddr(u.Hostname())
	loopback := strings.EqualFold(u.Hostname(), "localhost") || ipErr == nil && ip.IsLoopback()
	if ipErr == nil && !ip.IsPrivate() && !ip.IsLoopback() || u.Scheme != "https" && !(u.Scheme == "http" && loopback) {
		return fmt.Errorf("%w: edge gateways require private HTTPS or loopback HTTP", api.ErrInvalid)
	}
	return nil
}

func peerKey(id string) string { return "lamp:edge:peer:" + id }

func (v *ValkeyDirectory) GatewayURL(ctx context.Context, id string) (string, error) {
	if !edge.ValidBindingID(id) {
		return "", api.ErrInvalid
	}
	origin, err := v.client.HGet(ctx, peerKey(id), "origin").Result()
	if errors.Is(err, redis.Nil) {
		return "", ErrDisconnected
	}
	if err != nil {
		return "", err
	}
	if err := ValidateGatewayURL(origin); err != nil {
		return "", err
	}
	return origin, nil
}

// A restarting replica may reclaim an expired ID. A delayed heartbeat or
// shutdown from another process cannot change a live registration.
var claimPeer = redis.NewScript(`
local generation = redis.call('HGET', KEYS[1], 'generation')
if generation and generation ~= ARGV[1] then return 0 end
redis.call('HSET', KEYS[1], 'generation', ARGV[1], 'origin', ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return 1`)

var removePeer = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'generation') == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

// AdvertiseGateway acquires a renewable registration and returns a joined,
// idempotent stop function. Process death is covered by the registration TTL.
func (v *ValkeyDirectory) AdvertiseGateway(ctx context.Context, id, origin string, ttl time.Duration) (func(), error) {
	if !edge.ValidBindingID(id) || ttl < time.Millisecond {
		return nil, api.ErrInvalid
	}
	if err := ValidateGatewayURL(origin); err != nil {
		return nil, err
	}
	key := []string{peerKey(id)}
	token := rand.Text()
	interval := ttl / 3
	renew := func(parent context.Context) error {
		probe, cancel := context.WithTimeout(parent, min(interval, 3*time.Second))
		defer cancel()
		claimed, err := claimPeer.Run(probe, v.client, key, token, origin, ttl.Milliseconds()).Int()
		if err == nil && claimed == 0 {
			return fmt.Errorf("%w: edge gateway ID is already advertised", api.ErrConflict)
		}
		return err
	}
	if err := renew(ctx); err != nil {
		return nil, err
	}
	worker, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-worker.Done():
				cleanup, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
				_ = removePeer.Run(cleanup, v.client, key, token).Err()
				finish()
				return
			case <-ticker.C:
				if errors.Is(renew(worker), api.ErrConflict) {
					return
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}, nil
}
