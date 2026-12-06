package compliance

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

func TestErasureStorageRequiresOwnerAndLiveStores(t *testing.T) {
	for _, owner := range []api.Scope{{}, {TenantID: "x", UserID: "y"}} {
		ctx := t.Context()
		if EraseObjects(ctx, nil, nil, owner) == nil || EraseCache(ctx, nil, nil, owner) == nil ||
			EraseViews(ctx, nil, owner) == nil {
			t.Fatal("an unavailable plane was reported as erased")
		}
	}
}

func TestErasureCacheSweepsAllRevisionsAndKeepsForeignData(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR")
	}
	cache := redis.NewClient(&redis.Options{Addr: addr})
	defer cache.Close()
	testOwnerCacheErasure(t, cache)
}

func TestErasureCacheValkeyCluster(t *testing.T) {
	addrs := os.Getenv("LAMP_TEST_VALKEY_CLUSTER_ADDRS")
	if addrs == "" {
		t.Skip("set LAMP_TEST_VALKEY_CLUSTER_ADDRS")
	}
	cache := redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(addrs, ",")})
	defer cache.Close()
	testOwnerCacheErasure(t, cache)
}

func testOwnerCacheErasure(t *testing.T, cache redis.UniversalClient) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	o := api.Scope{TenantID: rand.Text() + "*[]", UserID: rand.Text() + "/:"}
	other := api.Scope{TenantID: rand.Text(), UserID: o.UserID}
	keep := ownerkeys.Window(other, "same")
	fence := ownerkeys.ErasureFence(o)
	defer cache.Del(ctx, keep)
	defer cache.Del(ctx, fence)
	keys := []string{ownerkeys.Prewarm(o), ownerkeys.MemoryRecall(o, "draft"), ownerkeys.WebSearch(o, "query"),
		ownerkeys.Heartbeat(o, "same", "run", 3), ownerkeys.Window(o, "same")}
	for i := range 1024 {
		keys = append(keys, ownerkeys.Window(o, "same")+":r"+strconv.Itoa(i+1))
	}
	_, err := cache.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, key := range keys {
			if ownerkeys.FenceForKey(key) != fence {
				t.Fatal("producer and eraser use different fences")
			}
			p.Set(ctx, key, "private", time.Minute)
		}
		p.Set(ctx, keep, "preserve", time.Minute)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := EraseCacheUniversal(ctx, nil, cache, o); err != nil {
			t.Fatal(err)
		}
		if n, err := cache.Exists(ctx, keys...).Result(); err != nil || n != 0 {
			t.Fatal("residual cache keys", n, err)
		}
		if v, err := cache.Get(ctx, keep).Result(); err != nil || v != "preserve" {
			t.Fatal("foreign cache entry changed", err)
		}
		if ttl, err := cache.TTL(ctx, fence).Result(); err != nil || ttl <= 0 || ttl > 15*time.Minute {
			t.Fatal("cache fence has invalid lifetime", ttl, err)
		}
	}
}

func TestErasureObjectsSweepsUnregisteredBlobsAndKeepsForeignData(t *testing.T) {
	endpoint, dsn := os.Getenv("LAMP_TEST_S3_ENDPOINT"), os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if endpoint == "" || dsn == "" {
		t.Skip("set LAMP_TEST_S3_ENDPOINT and LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := s3.New(s3.Config{Endpoint: endpoint, Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"),
		Region: os.Getenv("LAMP_TEST_S3_REGION"), AccessKey: os.Getenv("LAMP_TEST_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("LAMP_TEST_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_TEST_S3_SESSION_TOKEN")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	o := api.Scope{TenantID: rand.Text(), UserID: rand.Text() + "/with/path"}
	other := api.Scope{TenantID: rand.Text(), UserID: o.UserID}
	paths := func(o api.Scope) []string {
		return []string{ownerkeys.Artifacts(o) + "call/orphan", ownerkeys.Artifacts(o) + "session/blob",
			ownerkeys.Sandboxes(o) + "retired/archive.tar.zst", ownerkeys.Sandboxes(o) + "cold/archive.tar.zst",
			ownerkeys.Media(o) + "abandoned-upload"}
	}
	for _, scope := range []api.Scope{o, other} {
		for _, prefix := range []string{ownerkeys.Artifacts(scope), ownerkeys.Sandboxes(scope), ownerkeys.Media(scope)} {
			defer c.DeletePrefix(ctx, prefix)
		}
		for _, key := range paths(scope) {
			if err := c.Put(ctx, key, "text/plain", []byte("data")); err != nil {
				t.Fatal(err)
			}
		}
	}
	for range 2 {
		if err := EraseObjects(ctx, db, c, o); err != nil {
			t.Fatal(err)
		}
		for _, key := range paths(o) {
			if _, err := c.Get(ctx, key, 256); !errors.Is(err, fs.ErrNotExist) {
				t.Fatal("residual private object or unreadable store", err)
			}
		}
		for _, key := range paths(other) {
			if data, err := c.Get(ctx, key, 256); err != nil || string(data) != "data" {
				t.Fatal("foreign object changed", err)
			}
		}
	}
}
