// Package skillcache owns the verified, bounded skill archive cache on a computer node.
package skillcache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/pkg/fault"
	"golang.org/x/sync/singleflight"
)

const DefaultBytes int64 = 256 << 20
const maxEntries = 4096

var ErrCapacity = fault.Limit(time.Second, errors.New("skill cache capacity exhausted"))

type Source interface {
	OpenBundle(context.Context, string) (io.ReadCloser, error)
}

type entry struct {
	digest string
	size   int64
}
type fill struct {
	group   singleflight.Group
	cancel  context.CancelFunc
	ctx     context.Context
	waiters int
}

type Cache struct {
	dir      string
	source   Source
	capacity int64
	mu       sync.Mutex
	used     int64 // includes space reserved for temporary files
	staging  int
	lru      list.List
	entries  map[string]*list.Element
	pins     map[string]int
	fills    map[string]*fill
	closed   bool
	wg       sync.WaitGroup
}

// New takes exclusive ownership of dir. NodeAgent holds the enclosing node
// directory lock for the cache's lifetime. A zero capacity selects DefaultBytes.
func New(dir string, capacity int64, source Source) (*Cache, error) {
	if dir == "" || capacity < 0 || source == nil {
		return nil, api.ErrInvalid
	}
	if capacity == 0 {
		capacity = DefaultBytes
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, api.ErrInvalid
	}
	c := &Cache{dir: dir, capacity: capacity, source: source, entries: make(map[string]*list.Element), pins: make(map[string]int), fills: make(map[string]*fill)}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	type stored struct {
		item     entry
		modified int64
	}
	var verified []stored
	for _, file := range files {
		if file.IsDir() {
			continue
		}
		name := filepath.Join(dir, file.Name())
		digest := "sha256:" + strings.TrimSuffix(file.Name(), ".tar.gz")
		if strings.HasPrefix(file.Name(), ".fetch-") {
			if err := os.Remove(name); err != nil {
				return nil, err
			}
			continue
		}
		if !strings.HasSuffix(file.Name(), ".tar.gz") || !skillbundle.ValidDigest(digest) {
			continue
		}
		info, err := file.Info()
		if err != nil {
			return nil, err
		}
		if info.Mode().IsRegular() && info.Size() > 0 && info.Size() <= min(int64(skillbundle.MaxCompressed), capacity) {
			f, err := os.Open(name)
			if err != nil {
				return nil, err
			}
			h := sha256.New()
			n, copyErr := io.Copy(h, io.LimitReader(f, info.Size()+1))
			closeErr := f.Close()
			if copyErr != nil || closeErr != nil {
				return nil, errors.Join(copyErr, closeErr)
			}
			if n == info.Size() && "sha256:"+hex.EncodeToString(h.Sum(nil)) == digest {
				verified = append(verified, stored{entry{digest, n}, info.ModTime().UnixNano()})
				continue
			}
		}
		if err := os.Remove(name); err != nil {
			return nil, err
		}
	}
	sort.SliceStable(verified, func(i, j int) bool { return verified[i].modified < verified[j].modified })
	for _, v := range verified {
		c.entries[v.item.digest] = c.lru.PushFront(v.item)
		c.used += v.item.size
	}
	return c, c.makeRoom(0, 0)
}
func (c *Cache) path(digest string) string {
	return filepath.Join(c.dir, strings.TrimPrefix(digest, "sha256:")+".tar.gz")
}

// makeRoom is called under mu (or during construction). Pins include callers
// waiting for their download, covering the gap between publication and open.
func (c *Cache) makeRoom(bytes int64, slots int) error {
	if bytes > c.capacity {
		return ErrCapacity
	}
	for e := c.lru.Back(); c.used > c.capacity-bytes || len(c.entries)+c.staging+slots > maxEntries; {
		if e == nil {
			return ErrCapacity
		}
		item := e.Value.(entry)
		prev := e.Prev()
		if c.pins[item.digest] == 0 {
			if err := os.Remove(c.path(item.digest)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			c.used -= item.size
			delete(c.entries, item.digest)
			c.lru.Remove(e)
		}
		e = prev
	}
	return nil
}
func (c *Cache) unpin(d string) {
	c.pins[d]--
	if c.pins[d] == 0 {
		delete(c.pins, d)
	}
}

type reader struct {
	*os.File
	cache  *Cache
	digest string
	once   sync.Once
	err    error
}

func (r *reader) Close() error {
	r.once.Do(func() {
		r.err = r.File.Close()
		r.cache.mu.Lock()
		defer r.cache.mu.Unlock()
		r.cache.unpin(r.digest)
	})
	return r.err
}
func (c *Cache) openPinned(d string) (io.ReadCloser, error) {
	f, err := os.Open(c.path(d))
	if err != nil {
		c.unpin(d)
		return nil, err
	}
	c.lru.MoveToFront(c.entries[d])
	return &reader{File: f, cache: c, digest: d}, nil
}

// Open returns a new file position and pins its archive through Close. Waiters
// can cancel independently. The last departing waiter cancels the shared GET.
func (c *Cache) Open(ctx context.Context, digest string) (io.ReadCloser, error) {
	if !skillbundle.ValidDigest(digest) {
		return nil, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, os.ErrClosed
	}
	c.pins[digest]++
	if c.entries[digest] != nil {
		r, err := c.openPinned(digest)
		c.mu.Unlock()
		return r, err
	}
	p := c.fills[digest]
	if p == nil {
		// Bound admission before creating any goroutine or issuing an object GET.
		if err := c.makeRoom(0, 1); err != nil {
			c.unpin(digest)
			c.mu.Unlock()
			return nil, err
		}
		c.staging++
		p = &fill{}
		p.ctx, p.cancel = context.WithCancel(context.WithoutCancel(ctx))
		c.fills[digest] = p
		c.wg.Add(1)
	}
	p.waiters++
	done := p.group.DoChan(digest, func() (any, error) {
		defer c.wg.Done()
		err := c.fetch(p.ctx, digest)
		c.mu.Lock()
		if c.fills[digest] == p {
			delete(c.fills, digest)
		}
		c.staging--
		p.cancel()
		c.mu.Unlock()
		return nil, err
	})
	c.mu.Unlock()
	var err error
	select {
	case <-ctx.Done():
		err = ctx.Err()
	case result := <-done:
		err = result.Err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p.waiters--
	if p.waiters == 0 && c.fills[digest] == p {
		delete(c.fills, digest)
		p.cancel()
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && c.closed {
		err = os.ErrClosed
	}
	if err != nil {
		c.unpin(digest)
		return nil, err
	}
	return c.openPinned(digest)
}

func (c *Cache) fetch(ctx context.Context, digest string) error {
	src, err := c.source.OpenBundle(ctx, digest)
	if err != nil {
		return err
	}
	defer src.Close()
	f, err := os.CreateTemp(c.dir, ".fetch-")
	if err != nil {
		return err
	}
	var total int64
	defer func() {
		f.Close()
		os.Remove(f.Name())
		c.mu.Lock()
		c.used -= total // transferred to the resident entry on successful commit
		c.mu.Unlock()
	}()
	h := sha256.New()
	buf := make([]byte, 32<<10)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := src.Read(buf)
		if n > 0 {
			if total+int64(n) > int64(skillbundle.MaxCompressed) {
				return fmt.Errorf("%w: compressed skill too large", api.ErrInvalid)
			}
			c.mu.Lock()
			err := c.makeRoom(int64(n), 0)
			if err == nil {
				c.used += int64(n)
				total += int64(n)
			}
			c.mu.Unlock()
			if err != nil {
				return err
			}
			if _, err := f.Write(buf[:n]); err != nil {
				return err
			}
			h.Write(buf[:n])
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if total == 0 || "sha256:"+hex.EncodeToString(h.Sum(nil)) != digest {
		return fmt.Errorf("%w: skill bundle digest mismatch", api.ErrInvalid)
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), c.path(digest)); err != nil {
		return err
	}
	c.entries[digest] = c.lru.PushFront(entry{digest, total})
	total = 0
	return nil
}

// Close cancels unfinished fills and waits for their temporary files to be removed.
func (c *Cache) Close() {
	c.mu.Lock()
	c.closed = true
	for _, p := range c.fills {
		p.cancel()
	}
	c.mu.Unlock()
	c.wg.Wait()
}
