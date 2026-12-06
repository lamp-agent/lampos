package skillcache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

type sourceFunc func(context.Context, string) (io.ReadCloser, error)

func (f sourceFunc) OpenBundle(ctx context.Context, d string) (io.ReadCloser, error) {
	return f(ctx, d)
}

func cacheFor(t *testing.T, dir string, limit int64, source Source) *Cache {
	t.Helper()
	c, err := New(dir, limit, source)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}
func read(ctx context.Context, c *Cache, d string, data []byte) error {
	r, err := c.Open(ctx, d)
	if err != nil {
		return err
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err == nil && !bytes.Equal(got, data) {
		return fmt.Errorf("got %q, want %q", got, data)
	}
	return err
}
func waitJoined(t *testing.T, c *Cache, d string, n int) {
	t.Helper()
	until := time.Now().Add(15 * time.Second)
	for time.Now().Before(until) {
		c.mu.Lock()
		actual := 0
		if p := c.fills[d]; p != nil {
			actual = p.waiters
		}
		c.mu.Unlock()
		if actual == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%d callers did not join the download", n)
}
func TestSingleGETConcurrentAndCancellation(t *testing.T) {
	for _, callers := range []int{10, 1000} {
		t.Run(fmt.Sprint(callers), func(t *testing.T) {
			data := []byte("identical archived skill")
			d := skillbundle.Digest(data)
			var calls atomic.Int32
			gate := make(chan struct{})
			src := sourceFunc(func(ctx context.Context, key string) (io.ReadCloser, error) {
				calls.Add(1)
				if key != d {
					return nil, api.ErrInvalid
				}
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-gate:
				}
				return io.NopCloser(bytes.NewReader(data)), nil
			})
			c := cacheFor(t, t.TempDir(), 128, src)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			canceled := make(chan error, 1)
			go func() { canceled <- read(ctx, c, d, data) }()
			waitJoined(t, c, d, 1)
			results := make(chan error, callers-1)
			for range callers - 1 {
				go func() { results <- read(t.Context(), c, d, data) }()
			}
			waitJoined(t, c, d, callers)
			cancel()
			if err := <-canceled; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			close(gate)
			for range callers - 1 {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
			if err := read(t.Context(), c, d, data); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 1 {
				t.Fatalf("%d source GETs", calls.Load())
			}
		})
	}
}

func TestAbandonedDownloadCancelsAndRetries(t *testing.T) {
	data := []byte("retry")
	d := skillbundle.Digest(data)
	started, stopped := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	src := sourceFunc(func(ctx context.Context, _ string) (io.ReadCloser, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-ctx.Done()
			close(stopped)
			return nil, ctx.Err()
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	})
	c := cacheFor(t, t.TempDir(), 64, src)
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- read(ctx, c, d, data) }()
	<-started
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := read(t.Context(), c, d, data); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("abandoned GET not cancelled")
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}

func TestBoundedLRUPinsAndRevalidatesDisk(t *testing.T) {
	var calls atomic.Int32
	objects := map[string][]byte{}
	for _, b := range []string{"one", "two", "new"} {
		objects[skillbundle.Digest([]byte(b))] = []byte(b)
	}
	src := sourceFunc(func(ctx context.Context, d string) (io.ReadCloser, error) {
		calls.Add(1)
		return io.NopCloser(bytes.NewReader(objects[d])), nil
	})
	dir := t.TempDir()
	c := cacheFor(t, dir, 6, src)
	get := func(name string) {
		t.Helper()
		if err := read(t.Context(), c, skillbundle.Digest([]byte(name)), []byte(name)); err != nil {
			t.Fatal(err)
		}
	}
	one, two, newest := skillbundle.Digest([]byte("one")), skillbundle.Digest([]byte("two")), skillbundle.Digest([]byte("new"))
	pin, err := c.Open(t.Context(), one)
	if err != nil {
		t.Fatal(err)
	}
	get("two")
	get("new")
	if _, err := os.Stat(c.path(two)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unpinned previous entry should be evicted", err)
	}
	b, err := io.ReadAll(pin)
	if err != nil || string(b) != "one" {
		t.Fatal(string(b), err)
	}
	pin2, err := c.Open(t.Context(), newest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Open(t.Context(), two); !errors.Is(err, ErrCapacity) {
		t.Fatal("pinned entries evicted", err)
	}
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}
	pin2.Close()
	get("one")
	get("two")
	if _, err := os.Stat(c.path(newest)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("LRU incorrect", err)
	}
	// Corrupt same-length bytes and leave an interrupted fill in the exclusive cache.
	c.Close()
	if err := os.WriteFile(c.path(one), []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".fetch-interrupted"), []byte("..."), 0600); err != nil {
		t.Fatal(err)
	}
	c = cacheFor(t, dir, 6, src)
	before := calls.Load()
	get("two")
	if calls.Load() != before {
		t.Fatal("valid stored entry fetched on restart")
	}
	get("one")
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 2 || calls.Load() != before+1 {
		t.Fatal(files, calls.Load(), err)
	}
}
func TestRejectBadDigestAndNeverCommitPartial(t *testing.T) {
	data := []byte("right bytes")
	d := skillbundle.Digest(data)
	var calls atomic.Int32
	src := sourceFunc(func(ctx context.Context, key string) (io.ReadCloser, error) {
		if calls.Add(1) == 1 {
			return io.NopCloser(bytes.NewReader([]byte("wrong bytes"))), nil
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	})
	dir := t.TempDir()
	c := cacheFor(t, dir, 1024, src)
	if _, err := c.Open(t.Context(), "../key"); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := c.Open(t.Context(), d); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatal(files, err)
	}
	if err := read(t.Context(), c, d, data); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}
