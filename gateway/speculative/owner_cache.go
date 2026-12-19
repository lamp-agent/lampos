package speculative

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/redis/go-redis/v9"
)

var putOwnerCache = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
if ARGV[3] == 'nx' and redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 1`)

// CacheOwnerValue fences search and prewarm writes against owner erasure.
func CacheOwnerValue(ctx context.Context, client *redis.Client, key, value string, ttl time.Duration, nx bool) bool {
	fence, fenceErr := ownerkeys.RequestFence(ctx, key)
	if fenceErr != nil || ttl < time.Millisecond {
		return false
	}
	mode := ""
	if nx {
		mode = "nx"
	}
	ok, err := putOwnerCache.Run(ctx, client, []string{key, fence}, value, ttl.Milliseconds(), mode).Int()
	return err == nil && ok == 1
}
