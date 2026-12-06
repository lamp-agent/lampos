package compliance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/redis/go-redis/v9"
)

// EraseCache sweeps all session lineages, abandoned drafts, search results,
// prewarm hints and advisory heartbeats. No SQL enumeration could reconstruct
// the cache keys for old policy revisions or unsubmitted drafts.
func EraseCache(ctx context.Context, db *sql.DB, cache *redis.Client, owner api.Scope) error {
	return EraseCacheUniversal(ctx, db, cache, owner)
}

// EraseCacheUniversal fences the owner, unlinks their keys on every primary,
// then verifies their absence in a separate sweep of every primary.
func EraseCacheUniversal(ctx context.Context, _ *sql.DB, cache redis.UniversalClient, owner api.Scope) error {
	if _, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID); err != nil {
		return err
	}
	prefix := ownerkeys.CachePrefix(owner)
	var visit func(context.Context, func(context.Context, *redis.Client) error) error
	switch c := cache.(type) {
	case *redis.Client:
		if c != nil {
			visit = func(ctx context.Context, fn func(context.Context, *redis.Client) error) error {
				return fn(ctx, c)
			}
		}
	case *redis.ClusterClient:
		if c != nil {
			visit = c.ForEachMaster
		}
	}
	if visit == nil {
		return errors.New("cache erasure requires a standalone or cluster Valkey client")
	}
	// Durable admission is already closed. Fence in-flight fills atomically
	// with respect to each producer's Lua check. This transient control bit
	// outlives the longest speculative request and contains no user payload.
	if err := cache.Set(ctx, ownerkeys.ErasureFence(owner), "1", 15*time.Minute).Err(); err != nil {
		return fmt.Errorf("fence owner cache: %w", err)
	}
	// A second complete pass must observe absence. On new writes or cache
	// outages the saga retries this plane and withholds the receipt.
	var swept map[string]bool
	for _, verify := range []bool{false, true} {
		visited := make(map[string]bool)
		var mu sync.Mutex // ForEachMaster runs callbacks concurrently.
		err := visit(ctx, func(ctx context.Context, primary *redis.Client) error {
			if err := sweepCachePrimary(ctx, primary, prefix, verify); err != nil {
				return err
			}
			mu.Lock()
			visited[primary.Options().Addr] = true
			mu.Unlock()
			return nil
		})
		if err != nil {
			return err
		}
		if len(visited) == 0 || verify && !maps.Equal(swept, visited) {
			return errors.New("Valkey primaries changed during cache erasure")
		}
		swept = visited
	}
	return nil
}

func sweepCachePrimary(ctx context.Context, primary *redis.Client, prefix string, verify bool) error {
	const batch = 256
	var cursor uint64
	for {
		keys, next, err := primary.Scan(ctx, cursor, prefix+"*", batch).Result()
		if err != nil {
			return fmt.Errorf("scan owner cache: %w", err)
		}
		for _, key := range keys {
			if !strings.HasPrefix(key, prefix) {
				return errors.New("cache scan returned a foreign key")
			}
		}
		if verify && len(keys) > 0 {
			return errors.New("owner cache did not drain")
		}
		// COUNT is a hint. The prefix supplies a single hash slot and each
		// UNLINK is bounded even when SCAN returns a large page.
		for len(keys) > 0 {
			n := min(batch, len(keys))
			if err := primary.Unlink(ctx, keys[:n]...).Err(); err != nil {
				return fmt.Errorf("unlink owner cache: %w", err)
			}
			keys = keys[n:]
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}
