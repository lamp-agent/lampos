package compliance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/redis/go-redis/v9"
)

// Use a real ClusterClient and its primary discovery, with a command hook
// serving each shard independently so the test also runs without Valkey.
type cacheCommands func(context.Context, redis.Cmder) error

func (h cacheCommands) ProcessHook(redis.ProcessHook) redis.ProcessHook { return redis.ProcessHook(h) }
func (h cacheCommands) DialHook(next redis.DialHook) redis.DialHook     { return next }
func (h cacheCommands) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestClusterCacheErasureSweepsAndVerifiesEveryMaster(t *testing.T) {
	owner := api.Scope{TenantID: "t[*]", UserID: "u"}
	prefix := ownerkeys.CachePrefix(owner)
	for _, tc := range []struct{ scenario, wantErr string }{
		{"drained", ""},
		{"residual", "owner cache did not drain"},
		{"verification unavailable", "shard unavailable"},
		{"lost primary", "primaries changed"},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			addrs := []string{"shard-a:6379", "shard-b:6379", "shard-c:6379"}
			var slots []redis.ClusterSlot
			for i, addr := range addrs {
				slots = append(slots, redis.ClusterSlot{Start: i * 16384 / len(addrs), End: (i+1)*16384/len(addrs) - 1,
					Nodes: []redis.ClusterNode{{Addr: addr}}})
			}
			var fenced atomic.Bool
			var removed atomic.Int32
			var passes [3]atomic.Int32
			client := redis.NewClusterClient(&redis.ClusterOptions{
				Addrs: addrs,
				ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
					if tc.scenario == "lost primary" && removed.Load() == int32(len(addrs)) {
						return slots[:2], nil
					}
					return slots, nil
				},
				NewClient: func(opt *redis.Options) *redis.Client {
					shard := slices.Index(addrs, opt.Addr)
					key := prefix + opt.Addr
					node := redis.NewClient(opt)
					node.AddHook(cacheCommands(func(_ context.Context, cmd redis.Cmder) error {
						args := cmd.Args()
						switch cmd.Name() {
						case "set":
							if args[1] != ownerkeys.ErasureFence(owner) || fenced.Swap(true) {
								return errors.New("unexpected fence")
							}
						case "scan":
							if !fenced.Load() || args[3] != prefix+"*" {
								return errors.New("unfenced or unscoped scan")
							}
							scan := cmd.(*redis.ScanCmd)
							if args[1] == uint64(0) {
								passes[shard].Add(1)
								// A page with no matches can still have a cursor.
								scan.SetVal(nil, 42)
								return nil
							}
							if args[1] != uint64(42) {
								return errors.New("unexpected cursor")
							}
							if passes[shard].Load() == 1 {
								scan.SetVal([]string{key}, 0)
								return nil
							}
							if removed.Load() != int32(len(addrs)) {
								return errors.New("verification started before all deletions completed")
							}
							if shard == 1 && tc.scenario == "residual" {
								scan.SetVal([]string{key}, 0)
							}
							if shard == 1 && tc.scenario == "verification unavailable" {
								return errors.New("shard unavailable")
							}
						case "unlink":
							if args[1] != key || len(args) != 2 {
								return errors.New("unlinked on wrong shard")
							}
							removed.Add(1)
						default:
							return fmt.Errorf("unexpected %s", cmd.Name())
						}
						return nil
					}))
					return node
				},
			})
			t.Cleanup(func() { client.Close() })
			err := EraseCacheUniversal(t.Context(), nil, client, owner)
			if (tc.wantErr == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("unexpected erasure result: %v", err)
			}
			for i := range passes {
				want := int32(2)
				if tc.scenario == "lost primary" && i == 2 {
					want = 1
				}
				if got := passes[i].Load(); got != want {
					t.Errorf("primary %d visited %d times", i, got)
				}
			}
		})
	}
}

func TestStandaloneCacheErasureRejectsForeignScanPage(t *testing.T) {
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	other := api.Scope{TenantID: "tenant", UserID: "bob"}
	cache := redis.NewClient(&redis.Options{})
	t.Cleanup(func() { cache.Close() })
	cache.AddHook(cacheCommands(func(_ context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "set":
		case "scan":
			cmd.(*redis.ScanCmd).SetVal([]string{ownerkeys.Prewarm(owner), ownerkeys.Prewarm(other)}, 0)
		default:
			t.Fatalf("unexpected operation on mixed-owner page: %s", cmd.Name())
		}
		return nil
	}))
	if err := EraseCache(t.Context(), nil, cache, owner); err == nil {
		t.Fatal("foreign data returned by scan did not stop erasure")
	}
}
