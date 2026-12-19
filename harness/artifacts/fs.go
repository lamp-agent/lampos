package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
)

// DirectoryBlobs stores immutable objects in a private directory owned by lampd.
type DirectoryBlobs struct {
	root string
	mu   sync.Mutex
}

func NewDirectoryBlobs(root string) (*DirectoryBlobs, error) {
	if root == "" {
		return nil, api.ErrInvalid
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	return &DirectoryBlobs{root: root}, nil
}

func (d *DirectoryBlobs) lookup(ctx context.Context, key string) (path string, exists bool, err error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if d.root == "" || !fs.ValidPath(key) || key == "." || strings.ContainsAny(key, "\\:\x00") || !filepath.IsLocal(key) {
		return "", false, api.ErrInvalid
	}
	// Do not follow links, including dangling links in a new object's parents.
	path = filepath.Join(d.root, filepath.FromSlash(key))
	name := d.root
	for part := range strings.SplitSeq(key, "/") {
		name = filepath.Join(name, part)
		info, err := os.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			return path, false, nil
		}
		if err != nil {
			return "", false, err
		}
		if (name != path && !info.IsDir()) || (name == path && !info.Mode().IsRegular()) {
			return "", false, api.ErrInvalid
		}
	}
	return path, true, nil
}

func (d *DirectoryBlobs) Put(ctx context.Context, key, mime string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	return d.PutStream(ctx, key, mime, bytes.NewReader(data), int64(len(data)), hex.EncodeToString(sum[:]))
}

func copyVerified(ctx context.Context, dst io.Writer, src io.Reader, size int64, digest string) error {
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(src, size+1))
	if err != nil {
		return err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != digest {
		return api.ErrConflict
	}
	return ctx.Err()
}

func (d *DirectoryBlobs) verify(ctx context.Context, key string, size int64, digest string) error {
	existing, err := d.OpenStream(ctx, key, size)
	if err != nil {
		return err
	}
	defer existing.Close()
	return copyVerified(ctx, io.Discard, existing, size, digest)
}

func (d *DirectoryBlobs) PutStream(ctx context.Context, key, _ string, src io.Reader, size int64, digest string) error {
	dest, exists, err := d.lookup(ctx, key)
	if err != nil {
		return err
	}
	if src == nil {
		return api.ErrInvalid
	}
	if size < 0 || !digestPattern.MatchString(digest) {
		return api.ErrConflict
	}
	// A retry must match both the stored bytes and the supplied stream.
	if exists {
		if err := d.verify(ctx, key, size, digest); err != nil {
			return err
		}
		return copyVerified(ctx, io.Discard, src, size, digest)
	}
	dir := filepath.Dir(dest)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".artifact-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := copyVerified(ctx, tmp, src, size, digest); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := d.install(ctx, tmp.Name(), dest); err != nil {
		// A concurrent upload may also win during a Windows rename.
		if check := d.verify(ctx, key, size, digest); !errors.Is(check, ErrNotFound) {
			return check
		}
		return err
	}
	return nil
}

// Rename can replace a concurrent winner on Unix. Serialize only the
// final existence check and rename, keeping streaming and sync parallel.
func (d *DirectoryBlobs) install(ctx context.Context, tmp, dest string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := os.Lstat(dest); err == nil {
		return fs.ErrExist
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Rename(tmp, dest)
}

func (d *DirectoryBlobs) open(ctx context.Context, key string) (*os.File, int64, error) {
	_, exists, err := d.lookup(ctx, key)
	if err != nil {
		return nil, 0, err
	}
	if !exists {
		return nil, 0, ErrNotFound
	}
	f, err := os.OpenInRoot(d.root, filepath.FromSlash(key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, 0, ErrNotFound
	}
	if err != nil {
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, 0, api.ErrInvalid
	}
	return f, info.Size(), nil
}

func (d *DirectoryBlobs) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	f, size, err := d.open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if offset < 0 || offset > size || length < 0 || length > size-offset {
		return nil, api.ErrInvalid
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(io.NewSectionReader(f, offset, length), buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (d *DirectoryBlobs) OpenStream(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	f, actual, err := d.open(ctx, key)
	if err != nil {
		return nil, err
	}
	if actual != size {
		f.Close()
		return nil, api.ErrConflict
	}
	return f, nil
}
